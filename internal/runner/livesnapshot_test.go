package runner

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
)

// liveFixture is finishFixture's placement running, as supervise leaves
// it, with live snapshots every interval, exports that return at once, and
// a disk sample taken (liveSkip needs one).
func liveFixture(t *testing.T, every time.Duration) *finishFixture {
	t.Helper()
	f := newFinishFixture(t)
	f.serveUploads(t)
	writeFile(t, f.bin+".fast."+volumeName("run1", "data"), "")
	f.p.mu.Lock()
	f.p.phase = "running"
	f.p.assign = &proto.Assign{RunID: "run1", TenantID: "t1", Epoch: 1, LiveSnapshotSec: int64(every / time.Second),
		Spec: spec.RunSpec{Workload: spec.Workload{Adapter: "claude-code"}}}
	f.p.session = "sess-1"
	f.p.lastDisk = 1
	f.p.liveIdle, f.p.liveBusy = make(chan struct{}, 1), make(chan struct{}, 1)
	f.p.mu.Unlock()
	// Its state on disk, as the uploader reads it (liveObsolete).
	if err := f.p.saveState(); err != nil {
		t.Fatal(err)
	}
	return f
}

// liveReports are the snapshot.live reports sent so far.
func (f *finishFixture) liveReports(t *testing.T) []proto.SnapshotLive {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []proto.SnapshotLive
	for _, fr := range f.reports {
		if fr.Type == proto.MsgSnapshotLive {
			var sl proto.SnapshotLive
			if err := json.Unmarshal(fr.Data, &sl); err != nil {
				t.Fatal(err)
			}
			out = append(out, sl)
		}
	}
	return out
}

// podmanCalls are the podman commands run so far whose first word is one
// of words, in order.
func (f *finishFixture) podmanCalls(words ...string) []string {
	var out []string
	for _, line := range strings.Split(strings.TrimSpace(f.podmanLog()), "\n") {
		if first, _, _ := strings.Cut(line, " "); slices.Contains(words, first) {
			out = append(out, line)
		}
	}
	return out
}

// noSnapshotFiles fails the test if a snapshot record or blob is left on
// the host.
func (f *finishFixture) noSnapshotFiles(t *testing.T) {
	t.Helper()
	entries, _ := os.ReadDir(filepath.Join(f.r.cfg.DataDir, "snapshots"))
	var left []string
	for _, e := range entries {
		left = append(left, e.Name())
	}
	if len(left) != 0 {
		t.Fatalf("left on the host: %v", left)
	}
}

// runEvent is the data of the first run event of type typ reported so far.
func (f *finishFixture) runEvent(typ string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, fr := range f.reports {
		var ev proto.RunEvent
		if fr.Type == proto.MsgRunEvent && json.Unmarshal(fr.Data, &ev) == nil && ev.Type == typ {
			return ev.Data
		}
	}
	return nil
}

// A live snapshot exports the state volumes, is reported with the agent's
// session, then uploaded, and its files deleted: the volumes went on
// changing, so the host keeps no copy of it. It is never taken for the
// placement's exit snapshot: the volumes' snapshot stays unset.
func TestLiveSnapshotReportedUploadedAndDeleted(t *testing.T) {
	f := liveFixture(t, time.Hour)
	if err := f.p.liveSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	reports := f.liveReports(t)
	if len(reports) != 1 {
		t.Fatalf("%d live reports, want 1", len(reports))
	}
	m := reports[0].Manifest
	if m.RunID != "run1" || m.Epoch != 1 || m.SessionID != "sess-1" || len(m.Volumes) != 1 || m.Volumes[0].Name != "data" || m.MoveStop != "" {
		t.Fatalf("manifest %+v", m)
	}
	rec, err := f.r.readRecord(m.SnapshotID)
	if err != nil || !rec.Reported || rec.Live == nil || !rec.Discard {
		t.Fatalf("record %+v (%v), want reported, live, discarded once uploaded", rec, err)
	}
	f.r.uploads.pass(context.Background())
	f.mu.Lock()
	uploaded := slices.Clone(f.uploaded)
	f.mu.Unlock()
	if !slices.Equal(uploaded, []string{m.Volumes[0].BlobID}) {
		t.Fatalf("uploaded %v, want %s", uploaded, m.Volumes[0].BlobID)
	}
	if _, err := os.Stat(f.r.blobPath(m.Volumes[0].BlobID)); !os.IsNotExist(err) {
		t.Errorf("the uploaded blob is still on the host (%v)", err)
	}
	if _, err := f.r.readRecord(m.SnapshotID); !os.IsNotExist(err) {
		t.Errorf("the uploaded live record is still on the host (%v)", err)
	}
	if f.p.state.VolumesSnapshot != "" {
		t.Errorf("the volumes' snapshot is %q: a live snapshot is not a local copy", f.p.state.VolumesSnapshot)
	}
}

// The container is paused for the export, so the volumes are read at one
// point in time, and unpaused after it; how long it was paused is in the
// snapshot's telemetry.
func TestLiveSnapshotExportsWhileThePlacementIsPaused(t *testing.T) {
	f := liveFixture(t, time.Hour)
	if err := f.p.liveSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"pause ctr-1", "volume export " + volumeName("run1", "data"), "unpause ctr-1"}
	if got := f.podmanCalls("pause", "volume", "unpause"); !slices.Equal(got, want) {
		t.Fatalf("podman %q, want %q", got, want)
	}
	waitFor(t, "no snapshot.local.completed", func() bool { return f.runEvent("snapshot.local.completed") != nil })
	if d := f.runEvent("snapshot.local.completed"); d["live"] != true || d["paused_ms"] == nil {
		t.Fatalf("snapshot.local.completed %v, want live with paused_ms", d)
	}
}

// The container is unpaused however the export ends: failed, cancelled,
// past the pause's bound, or a panic. Nothing of a snapshot that did not
// finish is left on the host.
func TestLiveSnapshotAlwaysUnpauses(t *testing.T) {
	export := "volume export " + volumeName("run1", "data")
	want := []string{"pause ctr-1", export, "unpause ctr-1"}
	t.Run("export failed", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		writeFile(t, f.bin+".failexport", "")
		if err := f.p.liveSnapshot(context.Background()); err == nil {
			t.Fatal("a failed export succeeded")
		}
		if got := f.podmanCalls("pause", "volume", "unpause"); !slices.Equal(got, want) {
			t.Fatalf("podman %q, want %q", got, want)
		}
		f.noSnapshotFiles(t)
		if len(f.liveReports(t)) != 0 {
			t.Fatal("a failed live snapshot was reported")
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
		ctx, cancel := context.WithCancel(context.Background())
		errc := make(chan error, 1)
		go func() { errc <- f.p.liveSnapshot(ctx) }()
		waitFor(t, "the export did not start", func() bool { _, err := os.Stat(f.bin + ".exporting"); return err == nil })
		cancel()
		select {
		case err := <-errc:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err %v, want context.Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the export was not cancelled")
		}
		if got := f.podmanCalls("pause", "volume", "unpause"); !slices.Equal(got, want) {
			t.Fatalf("podman %q, want %q", got, want)
		}
		f.noSnapshotFiles(t)
	})
	t.Run("past the bound", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
		defer func(d time.Duration) { livePauseMax = d }(livePauseMax)
		livePauseMax = 200 * time.Millisecond
		err := f.p.liveSnapshot(context.Background())
		if !errors.Is(err, errLivePauseTimeout) {
			t.Fatalf("err %v, want errLivePauseTimeout", err)
		}
		if got := f.podmanCalls("pause", "volume", "unpause"); !slices.Equal(got, want) {
			t.Fatalf("podman %q, want %q", got, want)
		}
		f.noSnapshotFiles(t)
	})
	t.Run("panic", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		func() {
			defer func() { _ = recover() }()
			_, _ = f.p.whilePaused(context.Background(), "ctr-1", func(context.Context) error { panic("export") })
		}()
		if got := f.podmanCalls("pause", "unpause"); !slices.Equal(got, []string{"pause ctr-1", "unpause ctr-1"}) {
			t.Fatalf("podman %q, want pause then unpause", got)
		}
	})
	t.Run("unpause failed", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		writeFile(t, f.bin+".failunpause", "")
		writeFile(t, f.bin+".inspect.ctr-1", `[{"State": {"Status": "paused"}}]`)
		err := f.p.liveSnapshot(context.Background())
		if err == nil || !strings.Contains(err.Error(), "unpause") {
			t.Fatalf("err %v, want the unpause's", err)
		}
		if n := len(f.podmanCalls("unpause")); n != 3 {
			t.Fatalf("%d unpause attempts, want 3", n)
		}
		waitFor(t, "no warning", func() bool { return f.runEvent(proto.EvWarning) != nil })
		f.noSnapshotFiles(t)
	})
}

// A pause that fails skips the snapshot: the volumes are never read while
// the workload may write them.
func TestLiveSnapshotSkippedWhenThePauseFails(t *testing.T) {
	f := liveFixture(t, time.Hour)
	writeFile(t, f.bin+".failpause", "")
	err := f.p.liveSnapshot(context.Background())
	if err == nil || !strings.Contains(err.Error(), "pause") {
		t.Fatalf("err %v, want the pause's", err)
	}
	if got := f.podmanCalls("volume"); len(got) != 0 {
		t.Fatalf("exported unpaused: %q", got)
	}
	f.noSnapshotFiles(t)
	if len(f.liveReports(t)) != 0 {
		t.Fatal("reported a live snapshot")
	}
}

// A stop cancels a live export under way: it would compete with the exit
// snapshot, which is newer. Nothing of it is left on the host.
func TestStopCancelsALiveExport(t *testing.T) {
	f := liveFixture(t, time.Hour)
	os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.p.mu.Lock()
	f.p.cancelLive = cancel
	f.p.mu.Unlock()
	errc := make(chan error, 1)
	go func() { errc <- f.p.liveSnapshot(ctx) }()
	waitFor(t, "the export did not start", func() bool { _, err := os.Stat(f.bin + ".exporting"); return err == nil })
	f.p.requestStop(context.Background(), "stop")
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a stop did not cancel the live export")
	}
	if got := f.podmanCalls("unpause"); len(got) != 1 {
		t.Fatalf("podman unpause %q, want once", got)
	}
	f.noSnapshotFiles(t)
	if len(f.liveReports(t)) != 0 {
		t.Fatal("reported a cancelled live snapshot")
	}
}

// One live export at a time on the host, and none while a command runs in
// the container (podman cannot exec into a paused one): the snapshot is
// put off, nothing paused. A command waits for an export under way.
func TestLiveSnapshotWaitsForTheHostAndTheContainer(t *testing.T) {
	t.Run("another export", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		f.r.liveExport.Lock()
		err := f.p.liveSnapshot(context.Background())
		f.r.liveExport.Unlock()
		if !errors.Is(err, errLiveBusy) {
			t.Fatalf("err %v, want errLiveBusy", err)
		}
		if got := f.podmanCalls("pause"); len(got) != 0 {
			t.Fatalf("paused: %q", got)
		}
	})
	t.Run("a command in the container", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		unlock := f.r.execLock("run1")
		err := f.p.liveSnapshot(context.Background())
		unlock()
		if !errors.Is(err, errLiveBusy) {
			t.Fatalf("err %v, want errLiveBusy", err)
		}
		if got := f.podmanCalls("pause"); len(got) != 0 {
			t.Fatalf("paused: %q", got)
		}
	})
	t.Run("a command waits for the export", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
		errc := make(chan error, 1)
		go func() { errc <- f.p.liveSnapshot(context.Background()) }()
		waitFor(t, "the export did not start", func() bool { _, err := os.Stat(f.bin + ".exporting"); return err == nil })
		locked := make(chan struct{})
		go func() { f.r.execLock("run1")(); close(locked) }()
		select {
		case <-locked:
			t.Fatal("a command ran in the paused container")
		case <-time.After(200 * time.Millisecond):
		}
		// Nor does another live export start meanwhile.
		if err := f.p.liveSnapshot(context.Background()); !errors.Is(err, errLiveBusy) || !strings.Contains(err.Error(), "another Run") {
			t.Fatalf("a second export: %v, want errLiveBusy for the host", err)
		}
		f.release()
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
		select {
		case <-locked:
		case <-time.After(10 * time.Second):
			t.Fatal("the command still waits after the export")
		}
	})
}

// A refused live report has its files deleted, never uploaded.
func TestLiveSnapshotRefusedIsDeleted(t *testing.T) {
	f := liveFixture(t, time.Hour)
	f.mu.Lock()
	f.refuse = map[string]bool{proto.MsgSnapshotLive: true}
	f.mu.Unlock()
	if err := f.p.liveSnapshot(context.Background()); err == nil {
		t.Fatal("a refused live snapshot succeeded")
	}
	f.noSnapshotFiles(t)
	f.r.uploads.pass(context.Background())
	if len(f.uploaded) != 0 {
		t.Fatalf("uploaded %v", f.uploaded)
	}
}

// A luxd that does not know live snapshots (older, mid-deploy) ends them
// for the placement at its first answer, rather than being asked again
// every second until the placement ends.
func TestLiveSnapshotsEndWhenLuxdDoesNotKnowThem(t *testing.T) {
	f := liveFixture(t, time.Hour)
	f.mu.Lock()
	f.nack = map[string]string{proto.MsgSnapshotLive: `unknown report type "snapshot.live"`}
	f.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := f.p.liveSnapshot(ctx)
	if !errors.Is(err, errLiveUnsupported) {
		t.Fatalf("err %v, want errLiveUnsupported", err)
	}
	f.noSnapshotFiles(t)
	// A generic workload: every interval takes one.
	f.p.mu.Lock()
	f.p.assign.LiveSnapshotSec = 1
	f.p.assign.Spec.Workload.Adapter = "generic"
	f.p.mu.Unlock()
	done := make(chan struct{})
	go func() { defer close(done); f.p.liveSnapshots(context.Background()) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the loop went on after luxd said it does not know live snapshots")
	}
}

// The exit snapshot's report does not mark a live record of the same
// placement reported: luxd may not have it.
func TestExitReportLeavesLiveRecordsAlone(t *testing.T) {
	f := liveFixture(t, time.Hour)
	live := &snapshotRecord{RunID: "run1", Epoch: 1, Created: time.Now().UnixMilli(), Discard: true,
		Live: &proto.Manifest{SnapshotID: "snap-live", RunID: "run1", Epoch: 1}}
	if err := f.r.saveSnapshotRecord("snap-live", live); err != nil {
		t.Fatal(err)
	}
	if err := f.r.saveSnapshotRecord("snap-exit", &snapshotRecord{RunID: "run1", Epoch: 1, Created: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	f.r.markReported("snap-exit")
	if rec, err := f.r.readRecord("snap-live"); err != nil || rec.Reported {
		t.Fatalf("live record %+v (%v), want unreported", rec, err)
	}
}

// The loop takes one when the interval passes, one early when a turn
// ends after work, none for an agent that did nothing, and none once the
// placement is stopping.
func TestLiveSnapshotLoop(t *testing.T) {
	f := liveFixture(t, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.p.liveSnapshots(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	// Idle without having worked: nothing to keep.
	f.p.noteActivity("idle")
	time.Sleep(200 * time.Millisecond)
	if n := len(f.liveReports(t)); n != 0 {
		t.Fatalf("%d live reports for an agent that did nothing", n)
	}
	// Worked, then idle before a third of the interval passed: too soon.
	f.p.noteActivity("busy")
	time.Sleep(50 * time.Millisecond)
	f.p.noteActivity("idle")
	time.Sleep(200 * time.Millisecond)
	if n := len(f.liveReports(t)); n != 0 {
		t.Fatalf("%d live reports within a third of the interval", n)
	}
	cancel()
	<-done

	// An interval short enough to have passed: the turn's end takes one.
	f.p.mu.Lock()
	f.p.assign.LiveSnapshotSec = 1
	f.p.mu.Unlock()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done = make(chan struct{})
	go func() { defer close(done); f.p.liveSnapshots(ctx2) }()
	f.p.noteActivity("busy")
	time.Sleep(500 * time.Millisecond)
	f.p.noteActivity("idle")
	waitFor(t, "no live snapshot after a turn ended", func() bool { return len(f.liveReports(t)) == 1 })
	// Its upload done, a stop ends the loop before the next one.
	f.r.uploads.pass(context.Background())
	f.p.mu.Lock()
	f.p.stopWhy = "preempt"
	f.p.mu.Unlock()
	f.p.noteActivity("busy")
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the loop did not end once the placement was stopping")
	}
	if n := len(f.liveReports(t)); n != 1 {
		t.Fatalf("%d live reports, want 1 (none once stopping)", n)
	}
}

// After a failure the loop tries again after liveRetry, doubling the wait
// for each failure in a row, never past the interval.
func TestLiveBackoff(t *testing.T) {
	defer func(d time.Duration) { liveRetry = d }(liveRetry)
	liveRetry = time.Minute
	for failures, want := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 10 * time.Minute, 10 * time.Minute} {
		if got := liveBackoff(failures, 10*time.Minute); got != want {
			t.Errorf("after %d failures: %s, want %s", failures+1, got, want)
		}
	}
	if got := liveBackoff(100, time.Hour); got != time.Hour {
		t.Errorf("after many failures: %s, want the interval", got)
	}
	for range 100 {
		if d := liveJitter(time.Minute); d > time.Minute || d < 54*time.Second {
			t.Fatalf("jitter %s outside [54s, 1m]", d)
		}
	}
}

// One live snapshot at a time: while one is still on the host (its upload
// pending), the next is skipped. So is one with nothing new, one before
// the volumes' size is known, and one the free disk space cannot hold.
func TestLiveSnapshotSkips(t *testing.T) {
	f := liveFixture(t, time.Hour)
	if why := f.p.liveSkip(true); why != "" {
		t.Fatalf("skipped: %s", why)
	}
	if err := f.p.liveSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if why := f.p.liveSkip(true); why == "" {
		t.Fatal("not skipped while the previous one is uploading")
	}
	f.r.uploads.pass(context.Background())
	if why := f.p.liveSkip(true); why != "" {
		t.Fatalf("skipped once uploaded: %s", why)
	}
	if why := f.p.liveSkip(false); why != "unchanged" {
		t.Fatalf("an unchanged placement: %q, want unchanged", why)
	}
	f.p.mu.Lock()
	f.p.lastDisk = 0
	f.p.mu.Unlock()
	if why := f.p.liveSkip(true); why == "" {
		t.Fatal("not skipped before the volumes' size is known")
	}
	f.p.mu.Lock()
	f.p.lastDisk = 1 << 62
	f.p.mu.Unlock()
	if why := f.p.liveSkip(true); why == "" {
		t.Fatal("not skipped with too little free disk space")
	}
}

// liveRecord saves a reported live snapshot record of run (epoch 1) with
// one blob on the host.
func liveRecord(t *testing.T, f *finishFixture, run, id string, created int64) string {
	t.Helper()
	blob := "blob-" + id
	writeFile(t, f.r.blobPath(blob), "x")
	m := &proto.Manifest{SnapshotID: id, RunID: run, Epoch: 1, Volumes: []proto.VolumeSnapshot{{Name: "data", Path: "/data", BlobID: blob, Size: 1}}}
	if err := f.r.saveSnapshotRecord(id, &snapshotRecord{RunID: run, Epoch: 1, Created: created, Reported: true,
		Discard: true, Live: m, Uploads: []pendingUpload{{BlobID: blob, Path: f.r.blobPath(blob), Size: 1}}}); err != nil {
		t.Fatal(err)
	}
	return blob
}

// exitSnapshotRecord saves a reported exit snapshot record of run (epoch 1) with
// one blob on the host.
func exitSnapshotRecord(t *testing.T, f *finishFixture, run, id string, created int64) string {
	t.Helper()
	blob := "blob-" + id
	writeFile(t, f.r.blobPath(blob), "x")
	if err := f.r.saveSnapshotRecord(id, &snapshotRecord{RunID: run, Epoch: 1, Created: created, Reported: true,
		Uploads: []pendingUpload{{BlobID: blob, Path: f.r.blobPath(blob), Size: 1}}}); err != nil {
		t.Fatal(err)
	}
	return blob
}

// runningRun records run's placement 1 as running on this host.
func runningRun(t *testing.T, f *finishFixture, run string) {
	t.Helper()
	if err := writeRunState(f.r.runDir(run), &runState{RunID: run, Epoch: 1, Phase: "started"}); err != nil {
		t.Fatal(err)
	}
}

// Exit snapshots upload before live ones, every Run's on the host: a
// resume elsewhere waits for an exit snapshot, and a spot reclaim leaves
// two minutes. Published artifacts come last.
func TestExitSnapshotsUploadBeforeLiveOnes(t *testing.T) {
	recs := map[string]*snapshotRecord{
		"art":   {RunID: "run2", Created: 1, Published: &proto.ArtifactPublished{}},
		"live":  {RunID: "run2", Created: 2, Live: &proto.Manifest{}},
		"exit":  {RunID: "run1", Created: 3},
		"check": {RunID: "run3", Created: 4, Checkpoint: &proto.CheckpointReady{}},
	}
	if got := uploadOrder(recs); !slices.Equal(got, []string{"exit", "check", "live", "art"}) {
		t.Fatalf("order %v, want exit, check, live, art", got)
	}

	f := liveFixture(t, time.Hour)
	runningRun(t, f, "run2")
	live := liveRecord(t, f, "run2", "snap-live", 1)
	exit := exitSnapshotRecord(t, f, "run1", "snap-exit", 2)
	f.r.uploads.pass(context.Background())
	f.mu.Lock()
	uploaded := slices.Clone(f.uploaded)
	f.mu.Unlock()
	if !slices.Equal(uploaded, []string{exit, live}) {
		t.Fatalf("uploaded %v, want %s (exit) then %s (live)", uploaded, exit, live)
	}
}

// A live snapshot's upload under way gives way to an exit snapshot as soon
// as it is reported, and is uploaded after it, if still wanted.
func TestAnExitSnapshotPreemptsALiveUpload(t *testing.T) {
	f := liveFixture(t, time.Hour)
	var mu sync.Mutex
	var puts []string
	first := true
	blocked := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			http.NotFound(w, r)
			return
		}
		id := path.Base(r.URL.Path)
		mu.Lock()
		block := first && id == "blob-snap-live"
		first = first && !block
		mu.Unlock()
		if block {
			// Read first: the server sees the client go only once the
			// body is read.
			_, _ = io.Copy(io.Discard, r.Body)
			close(blocked)
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		puts = append(puts, id)
		mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	f.r.api = newAPI(srv.URL, "token", "h1")
	runningRun(t, f, "run2")
	live := liveRecord(t, f, "run2", "snap-live", 1)
	passed := make(chan struct{})
	go func() { defer close(passed); f.r.uploads.pass(context.Background()) }()
	<-blocked
	exit := exitSnapshotRecord(t, f, "run1", "snap-exit", 2)
	f.r.snapshotAcked("snap-exit", proto.Ack{})
	select {
	case <-passed:
	case <-time.After(10 * time.Second):
		t.Fatal("the live upload was not preempted")
	}
	f.r.uploads.pass(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(puts, []string{exit, live}) {
		t.Fatalf("uploaded %v, want %s (exit) then %s (live)", puts, exit, live)
	}
}

// A live snapshot that can no longer become its Run's (its placement
// stopping, or its exit snapshot recorded) is deleted, not uploaded.
func TestObsoleteLiveSnapshotsAreNotUploaded(t *testing.T) {
	for name, setup := range map[string]func(t *testing.T, f *finishFixture){
		"stopping": func(t *testing.T, f *finishFixture) {
			if err := writeRunState(f.r.runDir("run2"), &runState{RunID: "run2", Epoch: 1, Phase: "started", StopReason: "preempt"}); err != nil {
				t.Fatal(err)
			}
		},
		"exited": func(t *testing.T, f *finishFixture) {
			if err := writeRunState(f.r.runDir("run2"), &runState{RunID: "run2", Epoch: 1, Phase: "exited"}); err != nil {
				t.Fatal(err)
			}
		},
		"exit snapshot recorded": func(t *testing.T, f *finishFixture) {
			runningRun(t, f, "run2")
			if err := f.r.saveSnapshotRecord("snap-exit", &snapshotRecord{RunID: "run2", Epoch: 1, Created: 5}); err != nil {
				t.Fatal(err)
			}
		},
		"a later placement": func(t *testing.T, f *finishFixture) {
			if err := writeRunState(f.r.runDir("run2"), &runState{RunID: "run2", Epoch: 2, Phase: "started"}); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := liveFixture(t, time.Hour)
			live := liveRecord(t, f, "run2", "snap-live", 1)
			setup(t, f)
			f.r.uploads.pass(context.Background())
			if slices.Contains(f.uploaded, live) {
				t.Fatalf("uploaded %v", f.uploaded)
			}
			if _, err := f.r.readRecord("snap-live"); !os.IsNotExist(err) {
				t.Fatalf("the live record is still on the host (%v)", err)
			}
			if _, err := os.Stat(f.r.blobPath(live)); !os.IsNotExist(err) {
				t.Fatalf("its blob is still on the host (%v)", err)
			}
		})
	}
}

// A placement that finishes deletes its live snapshots still on the host,
// acknowledged or not, before its exit snapshot: none of them can become
// the Run's once it stops, so none is reported or uploaded.
func TestFinishDeletesPendingLiveSnapshots(t *testing.T) {
	f := liveFixture(t, time.Hour)
	reported := liveRecord(t, f, "run1", "snap-reported", time.Now().UnixMilli())
	unreported := liveRecord(t, f, "run1", "snap-unreported", time.Now().UnixMilli())
	f.r.updateRecord("snap-unreported", func(r *snapshotRecord) { r.Reported = false })
	f.release()
	f.exitedAsSupervised(context.Background())
	if !f.p.waitDone(10 * time.Second) {
		t.Fatal("the placement did not end")
	}
	if got := f.types(); len(got) < 2 || got[0] != proto.MsgSnapshotDone {
		t.Fatalf("reports %v, want snapshot.done first and no snapshot.live", got)
	}
	for _, id := range []string{"snap-reported", "snap-unreported"} {
		if _, err := f.r.readRecord(id); !os.IsNotExist(err) {
			t.Errorf("live record %s is still on the host (%v)", id, err)
		}
	}
	f.r.uploads.pass(context.Background())
	for _, b := range []string{reported, unreported} {
		if slices.Contains(f.uploaded, b) {
			t.Errorf("uploaded live blob %s", b)
		}
	}
}

// A stop request deletes the placement's live snapshots still uploading.
func TestStopDeletesPendingLiveSnapshots(t *testing.T) {
	f := liveFixture(t, time.Hour)
	blob := liveRecord(t, f, "run1", "snap-live", time.Now().UnixMilli())
	// Its live snapshot loop runs, as supervise starts it.
	f.p.mu.Lock()
	f.p.cancelLive = func() {}
	f.p.mu.Unlock()
	f.p.requestStop(context.Background(), "stop")
	if _, err := f.r.readRecord("snap-live"); !os.IsNotExist(err) {
		t.Fatalf("the live record is still on the host (%v)", err)
	}
	if _, err := os.Stat(f.r.blobPath(blob)); !os.IsNotExist(err) {
		t.Fatalf("its blob is still on the host (%v)", err)
	}
}

// Once the adapter says the session it was given is lost, that session is
// no longer the placement's: a live snapshot taken before the agent
// reports its new one names none.
func TestSessionLostIsNotTheSnapshotsSession(t *testing.T) {
	f := liveFixture(t, time.Hour)
	f.p.mu.Lock()
	f.p.session = ""
	f.p.assign.Resume = &proto.ResumeInfo{SessionID: "sess-old"}
	f.p.mu.Unlock()
	if got := f.p.sessionID(); got != "sess-old" {
		t.Fatalf("session %q before, want sess-old", got)
	}
	appendEvent(t, f, proto.EvSessionLost, map[string]any{"sessionId": "sess-old", "reason": "no transcript"})
	tailToEnd(f)
	if got := f.p.sessionID(); got != "" {
		t.Fatalf("session %q after session.lost, want none", got)
	}
	waitFor(t, "no session.lost run event", func() bool { return f.runEvent(proto.RunEvSessionLost) != nil })
	if d := f.runEvent(proto.RunEvSessionLost); d["sessionId"] != "sess-old" {
		t.Fatalf("session.lost %v", d)
	}
	if err := f.p.liveSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r := f.liveReports(t); len(r) != 1 || r[0].Manifest.SessionID != "" {
		t.Fatalf("live reports %+v, want one without a session", r)
	}
}

// A placement re-adopted after a runner restart keeps taking live
// snapshots as its assignment said.
func TestReadoptedPlacementKeepsItsLiveSnapshots(t *testing.T) {
	f := newFinishFixture(t)
	f.release()
	f.p.state.Phase = "exited"
	f.p.state.Exit = &exitRecord{Code: 0, Reason: "stopped"}
	f.p.state.Spec = &spec.RunSpec{}
	f.p.state.LiveSnapshotSec = 60
	if err := writeRunState(f.p.dir, f.p.state); err != nil {
		t.Fatal(err)
	}
	f.r.mu.Lock()
	f.r.placements = map[string]*placement{}
	f.r.mu.Unlock()
	f.r.readopt(context.Background())
	p := f.r.placement("run1", 0)
	if p == nil {
		t.Fatal("not re-adopted")
	}
	p.mu.Lock()
	got := p.assign.LiveSnapshotSec
	p.mu.Unlock()
	if got != 60 {
		t.Fatalf("LiveSnapshotSec %d after a restart, want 60", got)
	}
	p.waitDone(10 * time.Second)
}
