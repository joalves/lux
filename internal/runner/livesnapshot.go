package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/marcioapm/lux/internal/hoststat"
	"github.com/marcioapm/lux/internal/ids"
	"github.com/marcioapm/lux/internal/proto"
)

// Live snapshots (docs/concepts.md#live-snapshots). While its container
// runs, a placement whose assignment asks for them (Assign.LiveSnapshotSec)
// exports its state volumes every interval, and early when the agent's
// turn ends, reports them (snapshot.live) and uploads them. Uploaded, the
// newest is the Run's restore point until the placement's exit snapshot
// is: a host lost before that one is uploaded (a spot reclaim) costs the
// work since the last live snapshot, not the whole placement's. Its blobs
// are deleted here once uploaded: the volumes went on changing.

// liveIdleShare: a turn's end takes a live snapshot early once
// 1/liveIdleShare of the interval has passed since the last one.
const liveIdleShare = 3

// liveRetry: how long the loop waits to try again after a snapshot it
// skipped (one still uploading, low disk) or one that failed. A variable
// for tests.
var liveRetry = time.Minute

// liveSnapshots takes the placement's live snapshots until ctx ends (its
// container exited, or a stop was requested: the exit snapshot follows).
func (p *placement) liveSnapshots(ctx context.Context) {
	// One a runner restart left unreported first: until luxd has it, no
	// newer one is taken (liveUploading).
	p.resendLive(ctx)
	p.mu.Lock()
	var every time.Duration
	if p.assign != nil {
		every = time.Duration(p.assign.LiveSnapshotSec) * time.Second
	}
	agent := p.assign != nil && p.assign.Spec.Workload.Adapter != "" && p.assign.Spec.Workload.Adapter != "generic"
	p.mu.Unlock()
	if every <= 0 {
		return
	}
	// An agent's volumes change only while it works: one idle since the
	// last snapshot (or since it started from its restored state) has
	// nothing new to keep. A generic workload's may change any time.
	dirty := !agent
	last := time.Now()
	timer := time.NewTimer(every)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.liveBusy:
			dirty = true
			continue
		case <-p.liveIdle:
			if !dirty || time.Since(last) < every/liveIdleShare {
				continue
			}
		case <-timer.C:
		}
		next := every
		switch why := p.liveSkip(dirty); why {
		case "stopping":
			return
		case "unchanged":
		case "":
			// Changes from here on are the next snapshot's.
			dirty = !agent
			last = time.Now()
			if err := p.liveSnapshot(ctx); err != nil {
				if ctx.Err() != nil {
					return
				}
				p.logf("live snapshot failed", "err", err)
				dirty = true
				next = min(liveRetry, every)
			}
		default:
			p.logf("live snapshot skipped", "why", why)
			next = min(liveRetry, every)
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(next)
	}
}

// liveSkip says why no live snapshot is taken now ("": take one):
// "stopping", the placement is ending (its exit snapshot follows);
// "unchanged", nothing to keep; else a reason to try again soon.
func (p *placement) liveSkip(dirty bool) string {
	p.mu.Lock()
	stopping := p.stopWhy != "" || p.stale || p.phase != "running"
	used := p.lastDisk
	p.mu.Unlock()
	switch {
	case stopping || p.r.evictBy.Load() != nil:
		return "stopping"
	case !dirty:
		return "unchanged"
	case p.liveUploading():
		return "the previous live snapshot is still on the host"
	case p.r.guard.state() != nil:
		return "the host is low on disk space"
	}
	// The blobs compress what the volumes hold: their used bytes (the
	// latest sample's) bound what the export writes.
	if d, err := hoststat.ReadDisk(p.r.cfg.DataDir); err == nil && d.Free < used {
		return "not enough free disk space for the export"
	}
	return ""
}

// liveUploading: a live snapshot of this Run is still on the host (being
// reported or uploaded). One at a time: a newer one would only queue
// behind it.
func (p *placement) liveUploading() bool {
	for _, rec := range p.r.snapshotRecords() {
		if rec.RunID == p.runID && rec.Live != nil {
			return true
		}
	}
	return false
}

// liveSnapshot exports the state volumes as a live snapshot, records it,
// reports it and has it uploaded. ctx ends the exports and the report; a
// report not acknowledged by then is sent again before the exit snapshot's
// (resendLive).
func (p *placement) liveSnapshot(ctx context.Context) (resultErr error) {
	snapID := ids.New(ids.Snapshot)
	started := time.Now()
	obsCtx := context.WithoutCancel(ctx)
	p.snapshotObservation(obsCtx, "snapshot.local.started", map[string]any{"snapshot_id": snapID, "live": true})
	defer func() {
		outcome, terminal := snapshotOutcome(resultErr, ctx)
		p.snapshotObservation(obsCtx, "snapshot.local."+terminal, map[string]any{
			"snapshot_id": snapID, "live": true, "elapsed_ms": time.Since(started).Milliseconds(), "outcome": outcome,
		})
	}()
	p.mu.Lock()
	vols := slices.Clone(p.state.Volumes)
	p.mu.Unlock()
	// The session first, as of now: the export that follows holds its
	// transcript so far.
	m := proto.Manifest{SnapshotID: snapID, RunID: p.runID, Epoch: p.epoch, SessionID: p.sessionID()}
	var uploads []pendingUpload
	var err error
	if m.Volumes, uploads, err = p.exportStateVolumes(obsCtx, ctx, snapID, vols, true); err != nil {
		return err
	}
	if len(m.Volumes) == 0 {
		return nil
	}
	rec := &snapshotRecord{RunID: p.runID, Epoch: p.epoch, Created: time.Now().UnixMilli(), Uploads: uploads, Live: &m, Discard: true}
	if err := p.r.saveSnapshotRecord(snapID, rec); err != nil {
		for _, up := range uploads {
			os.Remove(up.Path)
		}
		return err
	}
	return p.reportLive(ctx, snapID, rec)
}

// resendLive reports the placement's live snapshots recorded here but not
// acknowledged (a runner restart, or a stop, came between).
func (p *placement) resendLive(ctx context.Context) {
	for id, rec := range p.r.snapshotRecords() {
		if rec.Live != nil && !rec.Reported && rec.RunID == p.runID && rec.Epoch == p.epoch {
			if err := p.reportLive(ctx, id, rec); err != nil && ctx.Err() == nil {
				p.logf("live snapshot report", "snapshot", id, "err", err)
			}
		}
	}
}

// reportLive sends a live snapshot's report until luxd answers or ctx
// ends. Acknowledged, its blobs are uploaded (then deleted); refused, or
// its placement fenced off, its files are deleted. The placement's fate is
// never decided here: a stale answer fences it through its other reports.
func (p *placement) reportLive(ctx context.Context, snapID string, rec *snapshotRecord) error {
	for {
		if p.isStale() {
			removeSnapshotFiles(p.r, snapID, rec)
			return errStale
		}
		ack, err := p.r.conn.ReportAck(ctx, proto.Frame{Type: proto.MsgSnapshotLive, RunID: p.runID, Epoch: p.epoch,
			Data: proto.Marshal(proto.SnapshotLive{Manifest: *rec.Live})})
		switch {
		case errors.Is(err, errStale):
			removeSnapshotFiles(p.r, snapID, rec)
			return err
		case err == nil && ack.Refused:
			p.r.log.Warn("luxd refused the live snapshot; deleting its files", "run", p.runID, "snapshot", snapID)
			removeSnapshotFiles(p.r, snapID, rec)
			return fmt.Errorf("luxd refused live snapshot %s", snapID)
		case err == nil:
			p.r.updateRecord(snapID, func(r *snapshotRecord) { r.Reported = true })
			p.r.uploads.kick()
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// exportStateVolumes exports vols' state volumes as blobs of snapshot
// snapID (zstd), in order. On a failure, the blobs already written are
// deleted: a snapshot is whole or nothing (a volume it does not list is
// restored empty). exportCtx covers the exports; ctx the telemetry.
func (p *placement) exportStateVolumes(ctx, exportCtx context.Context, snapID string, vols []volumeRef, live bool) ([]proto.VolumeSnapshot, []pendingUpload, error) {
	out := []proto.VolumeSnapshot{}
	var uploads []pendingUpload
	for _, v := range vols {
		if v.Kind != "state" {
			continue
		}
		blobID := ids.New(ids.Blob)
		volumeStarted := time.Now()
		obs := func(extra map[string]any) map[string]any {
			m := map[string]any{"snapshot_id": snapID, "volume": v.Name, "codec": "zstd", "level": "default", "concurrency": 1}
			if live {
				m["live"] = true
			}
			maps.Copy(m, extra)
			return m
		}
		p.snapshotObservation(ctx, "snapshot.volume.started", obs(nil))
		size, sum, stats, err := p.r.writeBlobStats(blobID, zstd.SpeedDefault, func(w io.Writer) error { return p.r.pm.VolumeExport(exportCtx, v.Volume, w) })
		outcome, terminal := snapshotOutcome(err, exportCtx)
		p.snapshotObservation(ctx, "snapshot.volume."+terminal, obs(map[string]any{
			"outcome": outcome, "elapsed_ms": time.Since(volumeStarted).Milliseconds(),
			"raw_bytes": stats.rawBytes, "compressed_bytes": stats.compressedBytes,
			"stream_ms": stats.stream.Milliseconds(), "finalize_ms": stats.finalize.Milliseconds(), "sync_ms": stats.sync.Milliseconds(),
		}))
		if err != nil {
			// No record lists the blobs already written: nothing else removes them.
			for _, up := range uploads {
				os.Remove(up.Path)
			}
			return nil, nil, fmt.Errorf("export %s: %w", v.Name, err)
		}
		out = append(out, proto.VolumeSnapshot{Name: v.Name, Path: v.Path, BlobID: blobID, Size: size, SHA256: sum})
		uploads = append(uploads, pendingUpload{BlobID: blobID, Path: p.r.blobPath(blobID), Size: size})
	}
	return out, uploads, nil
}

// noteActivity wakes the live snapshot loop: busy marks the volumes
// changed, idle (a turn's end) may take a snapshot early. Never blocks.
func (p *placement) noteActivity(activity string) {
	ch := p.liveIdle
	if activity == "busy" {
		ch = p.liveBusy
	}
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}
