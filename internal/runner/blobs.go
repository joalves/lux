package runner

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/marcioapm/lux/internal/proto"
)

// Blobs live under <data>/snapshots/<blob id>.zst until uploaded and no
// longer needed locally.

func (r *Runner) blobPath(blobID string) string {
	return filepath.Join(r.cfg.DataDir, "snapshots", blobID+".zst")
}

func (r *Runner) recordPath(snapID string) string {
	return filepath.Join(r.cfg.DataDir, "snapshots", snapID+".json")
}

// writeBlob compresses what produce writes into a new blob file. Returns
// the compressed size and its sha256.
func (r *Runner) writeBlob(blobID string, produce func(io.Writer) error) (int64, string, error) {
	return r.writeBlobLevel(blobID, zstd.SpeedDefault, produce)
}

type blobStats struct {
	rawBytes, compressedBytes int64
	stream, finalize, sync    time.Duration
}

func (r *Runner) writeBlobLevel(blobID string, level zstd.EncoderLevel, produce func(io.Writer) error) (int64, string, error) {
	size, sum, _, err := r.writeBlobStats(blobID, level, produce)
	return size, sum, err
}

// stream measures the overlapping producer/read/compress/hash/write pipeline,
// not compressor CPU time. Finalization and file sync are measured separately.
func (r *Runner) writeBlobStats(blobID string, level zstd.EncoderLevel, produce func(io.Writer) error) (size int64, sum string, stats blobStats, err error) {
	return r.writeBlobStatsSync(blobID, level, true, produce)
}

// writeBlobStatsSync is writeBlobStats, with the file synced to disk only
// if sync: else the caller syncs it (syncFiles) before any record lists it.
func (r *Runner) writeBlobStatsSync(blobID string, level zstd.EncoderLevel, sync bool, produce func(io.Writer) error) (size int64, sum string, stats blobStats, err error) {
	path := r.blobPath(blobID)
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return 0, "", stats, err
	}
	h := sha256.New()
	cw := &countWriter{w: io.MultiWriter(f, h)}
	defer func() { stats.compressedBytes = cw.n }()
	zw, err := zstd.NewWriter(cw, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(1))
	if err != nil {
		f.Close()
		return 0, "", stats, err
	}
	raw := &countWriter{w: zw}
	start := time.Now()
	produceErr := produce(raw)
	stats.stream = time.Since(start)
	stats.rawBytes = raw.n
	start = time.Now()
	closeErr := zw.Close()
	stats.finalize = time.Since(start)
	if err := produceErr; err != nil || closeErr != nil {
		if err == nil {
			err = closeErr
		}
		f.Close()
		os.Remove(tmp)
		return 0, "", stats, err
	}
	if sync {
		start = time.Now()
		err = fsync(f)
		stats.sync = time.Since(start)
		if err != nil {
			f.Close()
			os.Remove(tmp)
			return 0, "", stats, err
		}
	}
	f.Close()
	if err := os.Rename(tmp, path); err != nil {
		return 0, "", stats, err
	}
	return cw.n, hex.EncodeToString(h.Sum(nil)), stats, nil
}

// fsync syncs a blob's file to disk. A variable for tests.
var fsync = (*os.File).Sync

// syncFiles syncs each upload's file to disk.
func syncFiles(uploads []pendingUpload) error {
	for _, up := range uploads {
		f, err := os.Open(up.Path)
		if err != nil {
			return err
		}
		err = fsync(f)
		f.Close()
		if err != nil {
			return fmt.Errorf("sync %s: %w", up.BlobID, err)
		}
	}
	return nil
}

type countWriter struct {
	w io.Writer
	n int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func (r *Runner) saveSnapshotRecord(snapID string, rec *snapshotRecord) error {
	r.diskChanged()
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return writeFileAtomic(r.recordPath(snapID), b, 0o600)
}

func (r *Runner) snapshotRecords() map[string]*snapshotRecord {
	out := map[string]*snapshotRecord{}
	entries, _ := os.ReadDir(filepath.Join(r.cfg.DataDir, "snapshots"))
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		if rec, err := readRecordFile(filepath.Join(r.cfg.DataDir, "snapshots", name)); err == nil {
			out[strings.TrimSuffix(name, ".json")] = rec
		}
	}
	return out
}

// readRecord is the record named id, or an fs.ErrNotExist.
func (r *Runner) readRecord(id string) (*snapshotRecord, error) {
	r.recordMu.Lock()
	defer r.recordMu.Unlock()
	return readRecordFile(r.recordPath(id))
}

func readRecordFile(path string) (*snapshotRecord, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rec snapshotRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return nil, err
	}
	return &rec, nil
}

// uploader uploads blobs in the background, in uploadOrder, retrying until
// luxd has them. Runs across restarts: pending uploads are on disk.
type uploader struct {
	r  *Runner
	kc chan struct{}
	// liveCancel ends the live snapshot upload under way, if any
	// (preemptLive); preempted, set by preemptLive, ends a pass before its
	// next live upload: the records it started from may be out of date.
	mu         sync.Mutex
	liveCancel context.CancelFunc
	preempted  bool
}

func newUploader(r *Runner) *uploader { return &uploader{r: r, kc: make(chan struct{}, 1)} }

func (u *uploader) kick() {
	select {
	case u.kc <- struct{}{}:
	default:
	}
}

// preemptLive ends a live snapshot's upload under way, and starts a new
// pass: an exit snapshot was reported (it goes first), or the live
// snapshot was deleted. The live one is uploaded again later, if it is
// still wanted.
func (u *uploader) preemptLive() {
	u.mu.Lock()
	if u.liveCancel != nil {
		u.liveCancel()
	}
	u.preempted = true
	u.mu.Unlock()
	u.kick()
}

func (u *uploader) loop(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		u.pass(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-u.kc:
		}
	}
}

func (u *uploader) pass(ctx context.Context) {
	// A Run's state.json is read once per pass, and only for records with
	// something to upload: a Run keeps up to maxPublished records besides
	// its snapshots', long after their uploads finished.
	staleEpochs := map[string]int{}
	// A preemption from here on ends this pass at its next live upload.
	u.mu.Lock()
	u.preempted = false
	u.mu.Unlock()
	records := u.r.snapshotRecords()
	for _, snapID := range uploadOrder(records) {
		rec := records[snapID]
		// Only once luxd has the report that lists them: before, it does
		// not know the blobs (and answers 404). A record that will never be
		// reported (its placement was fenced off, or a later placement of
		// the Run on this host replaced it) has nothing to upload: its
		// files go once its Run's local copy is discarded.
		if !rec.Reported {
			if rec.Discard && u.r.unreportable(rec) {
				removeSnapshotFiles(u.r, snapID, rec)
			}
			continue
		}
		if !rec.Discard && allUploaded(rec) {
			continue
		}
		// A live snapshot that can no longer become its Run's (an exit
		// snapshot of its placement is recorded, or the placement is
		// stopping or over) is deleted rather than uploaded.
		if rec.Live != nil && u.r.liveObsolete(rec, records) {
			removeSnapshotFiles(u.r, snapID, rec)
			continue
		}
		stale, ok := staleEpochs[rec.RunID]
		if !ok {
			stale = u.r.staleEpoch(rec.RunID)
			staleEpochs[rec.RunID] = stale
		}
		if rec.Epoch == stale {
			continue
		}
		done := true
		for _, up := range rec.Uploads {
			if up.Done {
				continue
			}
			started := time.Now()
			upCtx, cancel := ctx, context.CancelFunc(func() {})
			if rec.Live != nil {
				upCtx, cancel = context.WithCancel(ctx)
				u.mu.Lock()
				preempted := u.preempted
				if !preempted {
					u.liveCancel = cancel
				}
				u.mu.Unlock()
				if preempted {
					// An exit snapshot reported, or this one deleted, since
					// the pass read the records: the next pass starts again
					// from them, with what goes first.
					cancel()
					u.r.log.Info("live snapshot upload preempted", "run", rec.RunID, "snapshot_id", snapID, "blob", up.BlobID)
					return
				}
			}
			err := u.upload(upCtx, up)
			if rec.Live != nil {
				u.mu.Lock()
				u.liveCancel = nil
				u.mu.Unlock()
			}
			preempted := upCtx.Err() != nil && ctx.Err() == nil
			cancel()
			if preempted {
				// preemptLive: the next pass starts with what goes first.
				u.r.log.Info("live snapshot upload preempted", "run", rec.RunID, "snapshot_id", snapID, "blob", up.BlobID)
				return
			}
			outcome := "success"
			if err != nil {
				outcome = "failed"
			}
			u.r.log.Info("blob upload attempt", "run", rec.RunID, "epoch", rec.Epoch,
				"snapshot_id", snapID, "blob", up.BlobID, "bytes", up.Size,
				"elapsed_ms", time.Since(started).Milliseconds(), "outcome", outcome)
			var he *httpError
			if err != nil && errors.As(err, &he) && (he.Status == http.StatusNotFound || he.Status == http.StatusGone) {
				err = nil // luxd deleted it (retention): nothing to do
			}
			if err != nil {
				if ctx.Err() == nil {
					u.r.log.Warn("upload failed; will retry", "blob", up.BlobID, "err", err)
				}
				done = false
				break
			}
			// Durable per blob: a restart does not upload it again.
			u.r.updateRecord(snapID, func(cur *snapshotRecord) {
				for i := range cur.Uploads {
					if cur.Uploads[i].BlobID == up.BlobID {
						cur.Uploads[i].Done = true
					}
				}
			})
		}
		// A discarded Run's last uploads are done: nothing left to keep.
		if done && rec.Discard {
			removeSnapshotFiles(u.r, snapID, rec)
		}
	}
}

// uploadOrder: exit snapshots' (and git checkpoints') records first, of
// every Run on the host: a resume elsewhere waits for them, and a spot
// reclaim leaves two minutes. Then live snapshots' (a restore point only
// until the exit snapshot is), then published artifacts'. Each group
// oldest first.
func uploadOrder(records map[string]*snapshotRecord) []string {
	ids := slices.Collect(maps.Keys(records))
	slices.SortFunc(ids, func(a, b string) int {
		ra, rb := records[a], records[b]
		return cmp.Or(cmp.Compare(uploadRank(ra), uploadRank(rb)),
			cmp.Compare(ra.Created, rb.Created), strings.Compare(a, b))
	})
	return ids
}

func uploadRank(rec *snapshotRecord) int {
	switch {
	case rec.Published != nil:
		return 2
	case rec.Live != nil:
		return 1
	}
	return 0
}

// isExitSnapshot: rec is a placement's exit snapshot's record (not a live
// snapshot's, a checkpoint's or a published artifact's).
func isExitSnapshot(rec *snapshotRecord) bool {
	return rec.Live == nil && rec.Checkpoint == nil && rec.Published == nil
}

// liveObsolete: live snapshot rec can no longer become its Run's: its
// placement recorded an exit snapshot, or it is stopping, over or fenced
// off (its Run's local state says), so luxd will not promote it.
func (r *Runner) liveObsolete(rec *snapshotRecord, records map[string]*snapshotRecord) bool {
	for _, o := range records {
		if isExitSnapshot(o) && o.RunID == rec.RunID && o.Epoch == rec.Epoch {
			return true
		}
	}
	st, err := readRunState(r.runDir(rec.RunID))
	if err != nil {
		return true // the Run's local state is gone
	}
	return st.Epoch != rec.Epoch || st.Stale || st.StopReason != "" || st.Phase != "started"
}

func allUploaded(rec *snapshotRecord) bool {
	for _, up := range rec.Uploads {
		if !up.Done {
			return false
		}
	}
	return true
}

// markReported records that luxd has a snapshot's report; and so an
// earlier snapshot record of the same placement (same epoch: a restarted
// runner finished it again), whose report went through before the runner
// could mark it. Other placements' records, and published artifacts',
// checkpoints' and live snapshots' (reported on their own), are theirs
// alone.
func (r *Runner) markReported(snapID string) {
	var runID string
	var epoch int
	r.updateRecord(snapID, func(rec *snapshotRecord) {
		rec.Reported = true
		runID, epoch = rec.RunID, rec.Epoch
	})
	for id, rec := range r.snapshotRecords() {
		if id != snapID && !rec.Reported && isExitSnapshot(rec) && rec.RunID == runID && rec.Epoch == epoch {
			r.updateRecord(id, func(rec *snapshotRecord) { rec.Reported = true })
		}
	}
}

// snapshotAcked follows luxd's ack of a snapshot's report: its blobs are
// uploaded, or, if luxd refused the report (and so will never ask for
// them), its record and blob files are deleted.
func (r *Runner) snapshotAcked(snapID string, ack proto.Ack) {
	if !ack.Refused {
		r.markReported(snapID)
		// It goes before any live snapshot's upload under way.
		r.uploads.preemptLive()
		return
	}
	r.log.Warn("luxd refused the snapshot report; deleting its files", "snapshot", snapID)
	if rec, err := r.readRecord(snapID); err == nil {
		removeSnapshotFiles(r, snapID, rec)
	}
}

// unreportable: a record whose report will never be sent: its placement
// was fenced off, or the Run has a later placement on this host.
func (r *Runner) unreportable(rec *snapshotRecord) bool {
	st, err := readRunState(r.runDir(rec.RunID))
	if err != nil {
		return true // the Run's local state is gone
	}
	return st.Epoch > rec.Epoch || (st.Stale && st.Epoch == rec.Epoch)
}

// updateRecord changes a snapshot record on disk, from its current
// contents: each writer changes only its own fields.
func (r *Runner) updateRecord(snapID string, fn func(*snapshotRecord)) {
	r.recordMu.Lock()
	defer r.recordMu.Unlock()
	if rec, err := readRecordFile(r.recordPath(snapID)); err == nil {
		fn(rec)
		_ = r.saveSnapshotRecord(snapID, rec)
	}
}

// fallbackWarning: the streaming PUT fallback is logged once per process,
// so every byte going through luxd again does not go unnoticed.
var fallbackWarning sync.Once

func (u *uploader) upload(ctx context.Context, up pendingUpload) error {
	f, err := os.Open(up.Path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // its file is gone: nothing to upload
		}
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	err = u.r.api.uploadDirect(ctx, up.BlobID, f, fi.Size())
	if !errors.Is(err, errNoDirectUpload) {
		return err
	}
	fallbackWarning.Do(func() {
		u.r.log.Warn("luxd has no direct upload route; uploading blobs through luxd", "blob", up.BlobID)
	})
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return u.r.api.upload(ctx, up.BlobID, f, fi.Size())
}

// staleEpoch is the epoch of runID's placement that was fenced off on this
// host, or -1.
func (r *Runner) staleEpoch(runID string) int {
	st, err := readRunState(r.runDir(runID))
	if err != nil || !st.Stale {
		return -1
	}
	return st.Epoch
}

// discard deletes the local copy of a Run's state: luxd says it resumed
// elsewhere from an uploaded snapshot, its host TTL passed, or the disk
// guard needs the space and S3 holds the copy.
func (r *Runner) discard(ctx context.Context, runID string, beforeEpoch int) {
	r.discardUnless(ctx, runID, func(p *placement) bool { return p.epoch >= beforeEpoch })
}

// discardIdle is discard for a Run with no live placement here, checked
// under r.mu: an assignment of the Run arriving meanwhile keeps its copy.
// The disk guard and gcLoop discard through it alone.
func (r *Runner) discardIdle(ctx context.Context, runID string) bool {
	return r.discardUnless(ctx, runID, func(p *placement) bool { return p.liveState() != "" })
}

// discardUnless deletes runID's local copy unless keep, called under r.mu,
// holds for its placement here; whether it did.
func (r *Runner) discardUnless(ctx context.Context, runID string, keep func(*placement) bool) bool {
	r.mu.Lock()
	if p := r.placements[runID]; p != nil && keep(p) {
		r.mu.Unlock()
		return false
	}
	delete(r.placements, runID)
	r.mu.Unlock()
	r.diskChanged()
	r.removeRunLocal(ctx, runID)
	return true
}

func (r *Runner) removeRunLocal(ctx context.Context, runID string) {
	_ = r.pm.Remove(ctx, containerName(runID))
	vols, _ := r.pm.VolumeList(ctx, LabelRun+"="+runID)
	for _, v := range vols {
		_ = r.pm.VolumeRemove(ctx, v)
		r.forgetMountpoint(v)
	}
	r.egress.Remove(bridgeName(runID))
	_ = r.pm.NetworkRemove(ctx, networkName(runID))
	for snapID, rec := range r.snapshotRecords() {
		if rec.RunID != runID {
			continue
		}
		pending := false
		for _, up := range rec.Uploads {
			if !up.Done {
				pending = true
			}
		}
		if pending {
			// Still owed to luxd: the uploader deletes it once uploaded.
			r.updateRecord(snapID, func(cur *snapshotRecord) { cur.Discard = true })
			continue
		}
		removeSnapshotFiles(r, snapID, rec)
	}
	os.RemoveAll(r.runDir(runID))
	r.log.Info("discarded local copy", "run", runID)
}

func removeSnapshotFiles(r *Runner, snapID string, rec *snapshotRecord) {
	r.diskChanged()
	for _, up := range rec.Uploads {
		os.Remove(up.Path)
	}
	os.Remove(r.recordPath(snapID))
}

// gcLoop removes local state for Runs that ended here longer ago than the
// host TTL, once everything is uploaded.
func (r *Runner) gcLoop(ctx context.Context) {
	// Often enough that a copy outlives its TTL by at most half again.
	t := time.NewTicker(min(r.cfg.HostTTL/2, time.Minute))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		r.gcImages(ctx, r.cfg.HostTTL)
		entries, _ := os.ReadDir(filepath.Join(r.cfg.DataDir, "runs"))
		for _, e := range entries {
			st, err := readRunState(r.runDir(e.Name()))
			if err != nil || st.LastExitAt == 0 {
				continue
			}
			if st.Phase != "reported" && !st.Stale {
				continue
			}
			if time.Since(time.UnixMilli(st.LastExitAt)) < r.cfg.HostTTL {
				continue
			}
			r.discardIdle(ctx, e.Name())
		}
	}
}

// ---- restart: re-adopt containers ----------------------------------------

// readopt finds this runner's containers after a restart. Running ones are
// supervised again; ones that exited while the runner was down are
// finished (snapshot and report) now.
func (r *Runner) readopt(ctx context.Context) {
	entries, _ := os.ReadDir(filepath.Join(r.cfg.DataDir, "runs"))
	for _, e := range entries {
		st, err := readRunState(r.runDir(e.Name()))
		if err != nil || st.Stale {
			continue
		}
		p := &placement{
			r: r, runID: st.RunID, tenantID: st.TenantID, epoch: st.Epoch, dir: r.runDir(st.RunID),
			state: st, netClasses: st.Net, done: make(chan struct{}), stopWhy: st.StopReason, srvSet: loadServers(r.runDir(st.RunID), st.Epoch),
		}
		// No assignment after a restart: the spec it had, without secrets.
		if st.Spec != nil {
			p.assign = &proto.Assign{RunID: st.RunID, TenantID: st.TenantID, Epoch: st.Epoch, Spec: *st.Spec,
				LiveSnapshotSec: st.LiveSnapshotSec, Registry: st.Registry}
		}
		// A state written before the container id was recorded: the Run's
		// name, which nothing else on this host holds before readopt ends.
		if st.Container == "" && (st.Phase == "started" || st.Phase == "exited") {
			st.Container = containerName(st.RunID)
		}
		switch st.Phase {
		case "reported":
			p.phase = "done"
			close(p.done)
		case "exited":
			p.phase = "exited"
			r.log.Info("re-adopting exited placement", "run", st.RunID, "epoch", st.Epoch)
			go func() { defer close(p.done); p.finish(context.WithoutCancel(ctx), st.Exit) }()
		case "started":
			cs, _ := r.pm.Inspect(ctx, st.Container)
			if cs.Exists && cs.Status == "paused" {
				cs = p.resumeAdopted(ctx, st.Container)
			}
			if !cs.Exists {
				p.phase = "done"
				close(p.done)
				break
			}
			p.cgroup = cs.CgroupPath
			if cs.Running {
				// Before anything else: a running container must not spend a
				// moment without its egress rules.
				if err := p.applyEgress(ctx, p.state.Egress); err != nil {
					r.log.Error("re-adopt: egress; killing the container", "run", st.RunID, "err", err)
					_ = r.pm.Kill(ctx, st.Container, "KILL")
				}
				p.phase = "running"
				if p.stopWhy != "" {
					p.phase = "stopping"
				}
				if st.ReclaimKillAt > 0 {
					// The deadline survives the restart; it is never reset.
					p.reclaimAt, p.reclaimArmed = st.ReclaimKillAt, true
					p.armReclaimKill(ctx, time.UnixMilli(st.ReclaimKillAt))
				}
				r.log.Info("re-adopting running placement", "run", st.RunID, "epoch", st.Epoch)
				go func() {
					defer close(p.done)
					if err := p.dialShim(ctx); err != nil {
						r.log.Warn("re-adopt: shim", "run", st.RunID, "err", err)
					} else {
						p.sendServers()
						p.askRegistryScope(proto.AskAdopt)
					}
					p.supervise(context.WithoutCancel(ctx))
				}()
			} else {
				p.phase = "exited"
				go func() { defer close(p.done); p.supervise(context.WithoutCancel(ctx)) }()
			}
		default:
			// Assigned but never started: luxd redelivers the assignment
			// (unacked) or has given up on it.
			continue
		}
		r.placements[st.RunID] = p
	}
}

// ---- output streaming -------------------------------------------------------

// streamOutput sends a placement's records to luxd for a subscriber.
func (r *Runner) streamOutput(ctx context.Context, runID string, epoch int, s proto.OutputSubscribe) error {
	done := func() bool {
		r.mu.Lock()
		p := r.placements[runID]
		r.mu.Unlock()
		if p == nil || p.epoch != epoch {
			return true
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.phase == "exited" || p.phase == "done"
	}
	// The placement may not have created its runtime volume yet.
	path, err := r.outputFile(ctx, runID, epoch)
	for err != nil && s.Follow && !done() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
		path, err = r.outputFile(ctx, runID, epoch)
	}
	if err != nil {
		if done() {
			return nil // nothing was ever written
		}
		return err
	}
	var batch []proto.Record
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := r.conn.Send(ctx, proto.Frame{Type: proto.MsgOutputRecords, RunID: runID, Epoch: epoch,
			Data: proto.Marshal(proto.OutputRecords{SubID: s.SubID, Records: batch})})
		batch = batch[:0]
		return err
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	recs := make(chan proto.Record, 256)
	errc := make(chan error, 1)
	go func() {
		errc <- tailRecords(ctx, path, s.Since, s.Follow, done, func(rec proto.Record) error {
			select {
			case recs <- rec:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		close(recs)
	}()
	for {
		select {
		case rec, ok := <-recs:
			if !ok {
				if err := flush(); err != nil {
					return err
				}
				return <-errc
			}
			batch = append(batch, rec)
			if len(batch) >= 200 {
				if err := flush(); err != nil {
					return err
				}
			}
		case <-ticker.C:
			if err := flush(); err != nil {
				return err
			}
		}
	}
}

func (r *Runner) outputFile(ctx context.Context, runID string, epoch int) (string, error) {
	rt, err := r.mountpoint(ctx, runtimeVolume(runID))
	if err != nil {
		return "", err
	}
	return filepath.Join(rt, proto.OutputFile(epoch)), nil
}
