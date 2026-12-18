package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/marcioapm/lux/internal/hoststat"
	"github.com/marcioapm/lux/internal/ids"
	"github.com/marcioapm/lux/internal/proto"
)

// Live snapshots (docs/concepts.md#live-snapshots). While its container
// runs, a placement whose assignment asks for them (Assign.LiveSnapshotSec)
// exports its state volumes every interval, and early when the agent's
// turn ends, reports them (snapshot.live) and uploads them. The container
// is paused for the export, so each is one point in time: nothing writes
// the volumes while they are read. Uploaded, the newest is the Run's
// restore point until the placement's exit snapshot is: a host lost before
// that one is uploaded (a spot reclaim) costs the work since the last live
// snapshot, not the whole placement's. Its blobs are deleted here once
// uploaded: the volumes went on changing. Once the exit snapshot is
// reported, live snapshots not yet uploaded are deleted instead: none of
// them can become the Run's any more.

// liveIdleShare: a turn's end takes a live snapshot early once
// 1/liveIdleShare of the interval has passed since the last one.
const liveIdleShare = 3

// liveRetry: how long the loop waits to try again after a snapshot it
// skipped (one still uploading, low disk), and after a first failure; each
// failure in a row doubles it, up to the interval. A variable for tests.
var liveRetry = time.Minute

// livePauseMax bounds how long a live export keeps the container paused:
// one that takes longer is abandoned and the container resumed. Two in a
// row end the placement's live snapshots (its volumes are too large to
// export in that time). A variable for tests.
var livePauseMax = 5 * time.Minute

// livePodmanTimeout bounds each podman pause and unpause (a hung podman).
const livePodmanTimeout = time.Minute

var (
	// errLiveBusy: the snapshot was not taken now (another live export on
	// the host, or a command running in the container); taken soon.
	errLiveBusy = errors.New("busy")
	// errLivePauseTimeout: the export outlasted livePauseMax.
	errLivePauseTimeout = errors.New("the export took longer than the container may stay paused")
	// errLiveUnsupported: luxd does not know live snapshots (one older than
	// this runner): none is taken for the rest of the placement.
	errLiveUnsupported = errors.New("luxd does not take live snapshots")
)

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
	failures, timeouts := 0, 0
	// Jittered, so that Runs placed together do not export in step.
	timer := time.NewTimer(liveJitter(every))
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
		next := liveJitter(every)
		switch why := p.liveSkip(dirty); why {
		case "stopping":
			return
		case "unchanged":
		case "":
			// Changes from here on are the next snapshot's.
			dirty = !agent
			last = time.Now()
			err := p.liveSnapshot(ctx)
			switch {
			case err == nil:
				failures, timeouts = 0, 0
			case ctx.Err() != nil:
				return
			case errors.Is(err, errLiveUnsupported):
				p.logf("live snapshots off for this placement", "err", err)
				return
			case errors.Is(err, errLiveBusy):
				dirty = true
				next = min(liveRetry, every)
			case errors.Is(err, errLivePauseTimeout):
				dirty = true
				if timeouts++; timeouts >= 2 {
					p.logf("live snapshots off for this placement", "err", err)
					p.event(context.WithoutCancel(ctx), proto.EvWarning, map[string]any{"message": fmt.Sprintf(
						"live snapshots stopped: exporting the state volumes took longer than %s twice in a row, and the workload is paused while they export", livePauseMax)})
					return
				}
				p.logf("live snapshot abandoned", "err", err)
			default:
				p.logf("live snapshot failed", "err", err)
				dirty = true
				next = liveBackoff(failures, every)
				failures++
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

// liveJitter is d less up to a tenth of it, at random.
func liveJitter(d time.Duration) time.Duration {
	return d - rand.N(d/10+1)
}

// liveBackoff is the wait after failures+1 live snapshots failed in a
// row: liveRetry, doubled for each earlier failure, at most every.
func liveBackoff(failures int, every time.Duration) time.Duration {
	return min(liveRetry<<min(failures, 16), every)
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
	case used <= 0:
		// Before the first conclusive disk sample: nothing bounds what the
		// export would write.
		return "the state volumes' size is not known yet"
	}
	// The blobs compress what the volumes hold: their used bytes (the
	// latest sample's) bound what the export writes, which must leave the
	// disk guard's low mark free. One live export at a time on the host
	// (liveSnapshot), and the blobs of others still uploading are already
	// off the free space.
	var low int64
	if p.r.guard != nil {
		low = p.r.guard.lowFree
	}
	if d, err := hoststat.ReadDisk(p.r.cfg.DataDir); err == nil && d.Free-used < low {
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

// liveSnapshot exports the state volumes as a live snapshot, with the
// container paused (whilePaused), records it, reports it and has it
// uploaded. ctx ends the exports and the report; a report not acknowledged
// by then is sent again by the next live snapshot loop, unless the
// placement stops first (dropLive). errLiveBusy: another live export is
// under way on the host, or a command in the container.
func (p *placement) liveSnapshot(ctx context.Context) (resultErr error) {
	// One live export at a time on the host: each pauses its Run, and
	// several at once would each take longer, and fill the disk together.
	if !p.r.liveExport.TryLock() {
		return fmt.Errorf("%w: another Run's live snapshot is being exported", errLiveBusy)
	}
	defer p.r.liveExport.Unlock()
	// Nor while podman execs in the container (a push, a diff, a sync, a
	// checkpoint): it cannot exec into a paused one. Execs that start now
	// wait for the export.
	if !p.execMu.TryLock() {
		return fmt.Errorf("%w: a command is running in the container", errLiveBusy)
	}
	defer p.execMu.Unlock()
	snapID := ids.New(ids.Snapshot)
	started := time.Now()
	obsCtx := context.WithoutCancel(ctx)
	var paused time.Duration
	p.snapshotObservation(obsCtx, "snapshot.local.started", map[string]any{"snapshot_id": snapID, "live": true})
	defer func() {
		outcome, terminal := snapshotOutcome(resultErr, ctx)
		p.snapshotObservation(obsCtx, "snapshot.local."+terminal, map[string]any{
			"snapshot_id": snapID, "live": true, "elapsed_ms": time.Since(started).Milliseconds(), "outcome": outcome,
			"paused_ms": paused.Milliseconds(),
		})
	}()
	p.mu.Lock()
	vols := slices.Clone(p.state.Volumes)
	p.mu.Unlock()
	// The session first, as of now: the export that follows holds its
	// transcript so far. Read before the pause: nothing in the export
	// takes p.mu, which a write to the frozen shim may hold (sendShim)
	// until the container is resumed.
	m := proto.Manifest{SnapshotID: snapID, RunID: p.runID, Epoch: p.epoch, SessionID: p.sessionID()}
	ctr := p.container()
	var uploads []pendingUpload
	var err error
	paused, err = p.whilePaused(ctx, ctr, func(exportCtx context.Context) error {
		var err error
		m.Volumes, uploads, err = p.exportStateVolumes(obsCtx, exportCtx, snapID, vols, true)
		return err
	})
	if err != nil {
		// The export may have finished (the unpause failed): no record
		// lists its blobs, so nothing else would remove them.
		for _, up := range uploads {
			os.Remove(up.Path)
		}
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

// whilePaused runs export with container ctr paused, and returns how long
// it was. export's context ends with ctx (a stop) or after livePauseMax
// (errLivePauseTimeout). The container is unpaused however export ends: an
// error, ctx, a panic. A pause that fails runs nothing: the volumes are
// never read while the workload may write them.
func (p *placement) whilePaused(ctx context.Context, ctr string, export func(context.Context) error) (paused time.Duration, err error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	// Neither the pause nor the unpause is cut off halfway by ctx: a
	// container left paused would hold up the Run's work and its stop.
	bg := context.WithoutCancel(ctx)
	pctx, cancel := context.WithTimeout(bg, livePodmanTimeout)
	pauseErr := p.r.pm.Pause(pctx, ctr)
	cancel()
	start := time.Now()
	defer func() {
		// After a failed pause too: one that timed out may have frozen it.
		uerr := p.unpause(bg, ctr)
		if pauseErr != nil {
			return
		}
		paused = time.Since(start)
		p.logf("live snapshot: container resumed", "paused_ms", paused.Milliseconds())
		if uerr != nil {
			p.r.log.Error("live snapshot: the container is still paused", "run", p.runID, "epoch", p.epoch, "err", uerr)
			p.event(bg, proto.EvWarning, map[string]any{"message": "the container could not be resumed after a live snapshot: " + uerr.Error()})
			err = errors.Join(err, fmt.Errorf("unpause: %w", uerr))
		}
	}()
	if pauseErr != nil {
		return 0, fmt.Errorf("pause: %w", pauseErr)
	}
	exportCtx, stop := context.WithTimeout(ctx, livePauseMax)
	defer stop()
	if err := export(exportCtx); err != nil {
		if ctx.Err() != nil {
			// Abandoned for a stop: the exit snapshot follows.
			return 0, ctx.Err()
		}
		if errors.Is(exportCtx.Err(), context.DeadlineExceeded) {
			return 0, fmt.Errorf("%w (%s): %v", errLivePauseTimeout, livePauseMax, err)
		}
		return 0, err
	}
	return 0, nil
}

// unpause resumes a container paused for a live export, trying again
// while podman fails and the container is still paused.
func (p *placement) unpause(ctx context.Context, ctr string) error {
	var err error
	for attempt := range 3 {
		if attempt > 0 {
			time.Sleep(time.Second)
		}
		c, cancel := context.WithTimeout(ctx, livePodmanTimeout)
		if err = p.r.pm.Unpause(c, ctr); err == nil {
			cancel()
			return nil
		}
		st, ierr := p.r.pm.Inspect(c, ctr)
		cancel()
		if ierr == nil && (!st.Exists || st.Status != "paused") {
			return nil // never paused, or exited
		}
	}
	return err
}

// resendLive reports the placement's live snapshots recorded here but not
// acknowledged (a runner restart came between).
func (p *placement) resendLive(ctx context.Context) {
	for id, rec := range p.r.snapshotRecords() {
		if rec.Live != nil && !rec.Reported && rec.RunID == p.runID && rec.Epoch == p.epoch {
			if err := p.reportLive(ctx, id, rec); err != nil && ctx.Err() == nil {
				p.logf("live snapshot report", "snapshot", id, "err", err)
			}
		}
	}
}

// dropLive deletes the placement's live snapshots still on the host, sent
// or not, and ends an upload of one under way: the placement is stopping,
// so none of them can become the Run's (luxd forgets those it had once the
// exit snapshot is reported).
func (p *placement) dropLive() {
	dropped := false
	for id, rec := range p.r.snapshotRecords() {
		if rec.Live != nil && rec.RunID == p.runID && rec.Epoch == p.epoch {
			removeSnapshotFiles(p.r, id, rec)
			dropped = true
		}
	}
	if dropped {
		p.r.uploads.preemptLive()
	}
}

// reportLive sends a live snapshot's report until luxd answers or ctx
// ends. Acknowledged, its blobs are uploaded (then deleted); refused, or
// its placement fenced off, or luxd too old to know live snapshots, its
// files are deleted. The placement's fate is never decided here: a stale
// answer fences it through its other reports.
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
		case err != nil && ctx.Err() == nil && strings.Contains(err.Error(), "unknown report type"):
			// A luxd older than live snapshots (a rolling deploy): it will
			// not know this one later either.
			removeSnapshotFiles(p.r, snapID, rec)
			return fmt.Errorf("%w: %v", errLiveUnsupported, err)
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
