package runner

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	start = time.Now()
	err = f.Sync()
	stats.sync = time.Since(start)
	if err != nil {
		f.Close()
		return 0, "", stats, err
	}
	f.Close()
	if err := os.Rename(tmp, path); err != nil {
		return 0, "", stats, err
	}
	return cw.n, hex.EncodeToString(h.Sum(nil)), stats, nil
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

// uploader uploads blobs in the background, oldest first, retrying until
// luxd has them. Runs across restarts: pending uploads are on disk.
type uploader struct {
	r  *Runner
	kc chan struct{}
	// Snapshot ids whose upload this process announced (snapshot.upload.
	// started) and whose failure it reported (snapshot.upload.failed):
	// once each, not on every retry. Only the uploader's goroutine.
	started, failed map[string]time.Time
}

func newUploader(r *Runner) *uploader {
	return &uploader{r: r, kc: make(chan struct{}, 1), started: map[string]time.Time{}, failed: map[string]time.Time{}}
}

func (u *uploader) kick() {
	select {
	case u.kc <- struct{}{}:
	default:
	}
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
	if hold := u.r.cfg.UploadHold; hold != "" {
		if _, err := os.Stat(hold); err == nil {
			return
		}
	}
	// A Run's state.json is read once per pass, and only for records with
	// something to upload: a Run keeps up to maxPublished records besides
	// its snapshots', long after their uploads finished.
	staleEpochs := map[string]int{}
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
		stale, ok := staleEpochs[rec.RunID]
		if !ok {
			stale = u.r.staleEpoch(rec.RunID)
			staleEpochs[rec.RunID] = stale
		}
		if rec.Epoch == stale {
			continue
		}
		u.announce(ctx, snapID, rec)
		done := true
		for _, up := range rec.Uploads {
			if up.Done {
				continue
			}
			started := time.Now()
			err := u.upload(ctx, up)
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
					u.uploadFailed(ctx, snapID, rec, up)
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
		if done {
			u.uploadCompleted(ctx, snapID, rec)
		}
		// A discarded Run's last uploads are done: nothing left to keep.
		if done && rec.Discard {
			removeSnapshotFiles(u.r, snapID, rec)
		}
	}
}

// Upload observations (snapshot.upload.*), as snapshotObservation's: a
// snapshot's upload, not a published artifact's or a checkpoint's. started
// once per snapshot and process, when its first pending blob is tried;
// failed once until it completes, at the first failed attempt (it is
// retried every pass; the blob upload attempt log has each); completed
// when its last blob is in S3. A blob luxd deleted (retention) counts as
// done. elapsed_ms is from started.
func (u *uploader) announce(ctx context.Context, snapID string, rec *snapshotRecord) {
	if !snapshotUpload(rec) || allUploaded(rec) {
		return
	}
	if _, ok := u.started[snapID]; ok {
		return
	}
	u.started[snapID] = time.Now()
	var pending int
	var bytes int64
	for _, up := range rec.Uploads {
		if !up.Done {
			pending++
			bytes += up.Size
		}
	}
	u.r.observe(ctx, rec.RunID, rec.Epoch, "snapshot.upload.started",
		map[string]any{"snapshot_id": snapID, "blobs": pending, "bytes": bytes})
}

func (u *uploader) uploadFailed(ctx context.Context, snapID string, rec *snapshotRecord, up pendingUpload) {
	start, ok := u.started[snapID]
	if !ok {
		return
	}
	if _, reported := u.failed[snapID]; reported {
		return
	}
	u.failed[snapID] = time.Now()
	u.r.observe(ctx, rec.RunID, rec.Epoch, "snapshot.upload.failed",
		map[string]any{"snapshot_id": snapID, "blob": up.BlobID, "bytes": up.Size,
			"elapsed_ms": time.Since(start).Milliseconds(), "retrying": true})
}

func (u *uploader) uploadCompleted(ctx context.Context, snapID string, rec *snapshotRecord) {
	start, ok := u.started[snapID]
	if !ok {
		return
	}
	delete(u.started, snapID)
	delete(u.failed, snapID)
	var bytes int64
	for _, up := range rec.Uploads {
		bytes += up.Size
	}
	u.r.observe(ctx, rec.RunID, rec.Epoch, "snapshot.upload.completed",
		map[string]any{"snapshot_id": snapID, "blobs": len(rec.Uploads), "bytes": bytes,
			"elapsed_ms": time.Since(start).Milliseconds(), "outcome": "success"})
}

// snapshotUpload: rec is a placement's exit snapshot, not a published
// artifact's or a checkpoint's record.
func snapshotUpload(rec *snapshotRecord) bool { return rec.Published == nil && rec.Checkpoint == nil }

// uploadOrder: snapshots' records before published artifacts' (a resume
// elsewhere waits for a snapshot), each group oldest first.
func uploadOrder(records map[string]*snapshotRecord) []string {
	ids := slices.Collect(maps.Keys(records))
	slices.SortFunc(ids, func(a, b string) int {
		ra, rb := records[a], records[b]
		return cmp.Or(cmp.Compare(btoi(ra.Published != nil), btoi(rb.Published != nil)),
			cmp.Compare(ra.Created, rb.Created), strings.Compare(a, b))
	})
	return ids
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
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
// could mark it. Other placements' records, and published artifacts'
// (reported on their own), are theirs alone.
func (r *Runner) markReported(snapID string) {
	var runID string
	var epoch int
	r.updateRecord(snapID, func(rec *snapshotRecord) {
		rec.Reported = true
		runID, epoch = rec.RunID, rec.Epoch
	})
	for id, rec := range r.snapshotRecords() {
		if id != snapID && !rec.Reported && rec.Published == nil && rec.Checkpoint == nil && rec.RunID == runID && rec.Epoch == epoch {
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
			p.assign = &proto.Assign{RunID: st.RunID, TenantID: st.TenantID, Epoch: st.Epoch, Spec: *st.Spec}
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
