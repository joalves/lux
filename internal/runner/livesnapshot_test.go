package runner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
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

	"github.com/marcioapm/lux/internal/hoststat"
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

// A runner restart during a live export's pause (a crash, a deploy) finds
// the container paused: it resumes it and supervises it as running. One it
// cannot resume is killed, never left frozen (podman wait would not
// return), and finished as exited.
func TestReadoptResumesAPausedContainer(t *testing.T) {
	adopt := func(t *testing.T, flags ...string) (*reclaimRig, *placement) {
		t.Helper()
		g := newReclaimRig(t, false, flags...)
		p := g.running(t)
		p.state.Egress = &egressState{Unrestricted: true, Interface: "lux0", Gateway: "10.88.0.1"}
		if err := p.saveState(); err != nil {
			t.Fatal(err)
		}
		writeFile(t, g.bin+".paused", "")
		listenShim(t, filepath.Join(g.rt, "shim.sock"), p.dir)
		g.r.placements = map[string]*placement{}
		g.r.readopt(g.ctx)
		q := g.r.placements["run1"]
		if q == nil {
			t.Fatal("not re-adopted")
		}
		return g, q
	}
	t.Run("resumed", func(t *testing.T) {
		g, q := adopt(t)
		if st := q.liveState(); st != "running" {
			t.Fatalf("re-adopted as %q, want running", st)
		}
		if _, err := os.Stat(g.bin + ".paused"); !os.IsNotExist(err) {
			t.Fatal("the container is still paused")
		}
		if log, _ := os.ReadFile(g.bin + ".log"); !strings.Contains(string(log), "unpause ctr-1") {
			t.Fatalf("no unpause; podman:\n%s", log)
		}
		if slices.Contains(g.signals(), "KILL") {
			t.Fatal("a container that could be resumed was killed")
		}
		eventually(t, "the re-adopted placement never reached its shim", func() bool {
			q.mu.Lock()
			defer q.mu.Unlock()
			return q.shimEnc != nil
		})
		writeFile(t, g.bin+".dead", "")
		mustEnd(t, q, "the placement never ended")
	})
	// A later placement of the Run on this host finds the earlier one's
	// container still paused (a restart after a crash it did not survive):
	// it is killed before the volumes are restored, as a running one is.
	t.Run("a later placement", func(t *testing.T) {
		g := newReclaimRig(t, false)
		p := g.running(t)
		writeFile(t, g.bin+".ctr", containerName("run1"))
		writeFile(t, g.bin+".paused", "")
		if err := p.stopPrevious(g.ctx); err != nil {
			t.Fatal(err)
		}
		if !g.killed() {
			t.Fatalf("the earlier placement's paused container was not killed (signals %v)", g.signals())
		}
	})
	t.Run("cannot be resumed", func(t *testing.T) {
		g, q := adopt(t, "failunpause")
		if !g.killed() {
			t.Fatalf("a container that could not be resumed was not killed (signals %v)", g.signals())
		}
		if st := q.liveState(); st == "running" {
			t.Fatal("a killed container re-adopted as running")
		}
		mustEnd(t, q, "the placement never ended")
	})
}

// A write to the shim never holds the placement's lock: the heartbeat
// (livePlacements) and a stop go on while one waits. A write during a live
// export waits for the container to be resumed, so a large input never
// fills the socket of a frozen shim; a stop that arrives then ends the
// export, so the input and the stop behind it go on.
func TestShimWritesDoNotStallTheHost(t *testing.T) {
	large := proto.Input{RequestID: "in-1", Text: strings.Repeat("x", 8<<20)}
	heartbeatReturns := func(t *testing.T, f *finishFixture) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			defer close(done)
			if ps := f.r.livePlacements(); len(ps) != 1 {
				t.Errorf("%d live placements, want 1", len(ps))
			}
			f.r.hello(context.Background())
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("the heartbeat path is blocked behind a write to the shim")
		}
	}
	t.Run("during an export", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		f.r.control = newSerialQueues()
		os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
		// Each write as it starts, with whether the container is paused.
		var writes sync.Map
		defer func(h func(proto.ShimMsg)) { shimWriting = h }(shimWriting)
		shimWriting = func(m proto.ShimMsg) {
			_, err := os.Stat(f.bin + ".paused")
			writes.Store(m.Type, err == nil)
		}
		queued := make(chan struct{})
		runner, shim := net.Pipe()
		t.Cleanup(func() { runner.Close(); shim.Close() })
		var got sync.Map
		go func() {
			sc := bufio.NewScanner(shim)
			sc.Buffer(nil, 64<<20)
			for sc.Scan() {
				var m proto.ShimMsg
				_ = json.Unmarshal(sc.Bytes(), &m)
				got.Store(m.Type, time.Now())
			}
		}()
		f.p.mu.Lock()
		f.p.shimConn, f.p.shimEnc = runner, json.NewEncoder(runner)
		f.p.mu.Unlock()
		errc := make(chan error, 1)
		go func() { errc <- f.p.liveSnapshot(context.Background()) }()
		waitFor(t, "the export did not start", func() bool { _, err := os.Stat(f.bin + ".exporting"); return err == nil })
		f.r.conn.dispatch(context.Background(), proto.Frame{Type: proto.MsgInput, RunID: "run1", Epoch: 1, Data: proto.Marshal(large)})
		// The input is handled (it waits on the export) once the Run's queue
		// reaches a marker queued after it: never written meanwhile.
		f.r.control.enqueue("marker", func() { close(queued) })
		<-queued
		waitFor(t, "the input is not waiting for the export", func() bool {
			if f.p.execMu.TryRLock() {
				f.p.execMu.RUnlock()
				return false
			}
			return true
		})
		if _, ok := writes.Load(proto.ShimInput); ok {
			t.Fatal("an input was written to the shim while the container was paused")
		}
		heartbeatReturns(t, f)
		// The stop ends the export at once, though it is queued behind
		// the input, which waits for the export.
		f.r.conn.dispatch(context.Background(), proto.Frame{Type: proto.MsgStop, RunID: "run1", Epoch: 1, Data: proto.Marshal(proto.StopRequest{Reason: "stop"})})
		select {
		case err := <-errc:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err %v, want context.Canceled", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("a stop did not end the live export")
		}
		if got := f.podmanCalls("unpause"); len(got) != 1 {
			t.Fatalf("podman unpause %q, want once", got)
		}
		waitFor(t, "the input never reached the shim", func() bool { _, ok := got.Load(proto.ShimInput); return ok })
		waitFor(t, "the stop never reached the shim", func() bool { _, ok := got.Load(proto.ShimStop); return ok })
		in, _ := got.Load(proto.ShimInput)
		stop, _ := got.Load(proto.ShimStop)
		if stop.(time.Time).Before(in.(time.Time)) {
			t.Fatal("the stop overtook the input")
		}
		writes.Range(func(k, paused any) bool {
			if paused.(bool) {
				t.Errorf("%s written to the shim while the container was paused", k)
			}
			return true
		})
	})
	t.Run("a shim slow to read", func(t *testing.T) {
		f := liveFixture(t, time.Hour)
		runner, shim := net.Pipe() // nothing reads until the test does
		t.Cleanup(func() { runner.Close(); shim.Close() })
		f.p.mu.Lock()
		f.p.shimConn, f.p.shimEnc = runner, json.NewEncoder(runner)
		f.p.mu.Unlock()
		writing := make(chan struct{})
		defer func(h func(proto.ShimMsg)) { shimWriting = h }(shimWriting)
		var once sync.Once
		shimWriting = func(proto.ShimMsg) { once.Do(func() { close(writing) }) }
		sent := make(chan struct{})
		go func() { defer close(sent); f.p.input(context.Background(), large) }()
		<-writing // blocked in the write: nobody reads the pipe
		heartbeatReturns(t, f)
		stopped := make(chan struct{})
		go func() { defer close(stopped); f.p.requestStop(context.Background(), "stop") }()
		waitFor(t, "requestStop is blocked on the placement", func() bool { return f.p.liveState() == "stopping" })
		go func() { _, _ = io.Copy(io.Discard, shim) }()
		for _, ch := range []chan struct{}{sent, stopped} {
			select {
			case <-ch:
			case <-time.After(10 * time.Second):
				t.Fatal("a write never finished once the shim read")
			}
		}
	})
}

// A container a live export could not resume is frozen: nothing is
// written to its shim, and a stop resumes it if it can now, or kills it
// (podman stop refuses a paused container; its shim reads nothing).
func TestStopEndsAContainerLeftPaused(t *testing.T) {
	frozen := func(t *testing.T) *finishFixture {
		t.Helper()
		f := liveFixture(t, time.Hour)
		writeFile(t, f.bin+".failunpause", "")
		writeFile(t, f.bin+".inspect.ctr-1", `[{"State": {"Status": "paused"}}]`)
		if err := f.p.liveSnapshot(context.Background()); err == nil {
			t.Fatal("a snapshot whose container stayed paused succeeded")
		}
		if !f.p.frozen.Load() {
			t.Fatal("not marked frozen")
		}
		if err := f.p.sendShim(proto.ShimMsg{Type: proto.ShimInterrupt}); !errors.Is(err, errShimFrozen) {
			t.Fatalf("a write to a frozen shim: %v, want errShimFrozen", err)
		}
		return f
	}
	t.Run("still paused", func(t *testing.T) {
		f := frozen(t)
		f.p.requestStop(context.Background(), "stop")
		waitFor(t, "a container left paused was not killed", func() bool { return len(f.podmanCalls("kill")) == 1 })
		if got := f.podmanCalls("kill", "stop"); !slices.Equal(got, []string{"kill -s KILL ctr-1"}) {
			t.Fatalf("podman %q, want one kill -s KILL", got)
		}
	})
	t.Run("resumed for the stop", func(t *testing.T) {
		f := frozen(t)
		runner, shim := net.Pipe()
		t.Cleanup(func() { runner.Close(); shim.Close() })
		stops := make(chan struct{}, 1)
		go func() {
			sc := bufio.NewScanner(shim)
			for sc.Scan() {
				var m proto.ShimMsg
				if json.Unmarshal(sc.Bytes(), &m) == nil && m.Type == proto.ShimStop {
					stops <- struct{}{}
				}
			}
		}()
		f.p.mu.Lock()
		f.p.shimConn, f.p.shimEnc = runner, json.NewEncoder(runner)
		f.p.mu.Unlock()
		os.Remove(f.bin + ".failunpause")
		writeFile(t, f.bin+".inspect.ctr-1", `[{"State": {"Status": "running", "Running": true}}]`)
		f.p.requestStop(context.Background(), "stop")
		if f.p.frozen.Load() {
			t.Fatal("still marked frozen once resumed")
		}
		// The shim stops it as any other: its grace and its hooks.
		select {
		case <-stops:
		case <-time.After(10 * time.Second):
			t.Fatal("the resumed container's shim got no stop")
		}
		if got := f.podmanCalls("kill", "stop"); len(got) != 0 {
			t.Fatalf("podman %q for a container resumed for its stop: its shim stops it", got)
		}
	})
}

// As the runner exits (SIGTERM, a deploy), a live export under way is
// ended and its container resumed before the runner goes; none starts
// after.
func TestRunnerExitResumesAPausedContainer(t *testing.T) {
	f := liveFixture(t, time.Hour)
	os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
	errc := make(chan error, 1)
	go func() { errc <- f.p.liveSnapshot(context.Background()) }()
	waitFor(t, "the export did not start", func() bool { _, err := os.Stat(f.bin + ".exporting"); return err == nil })
	f.r.endLiveExports(10 * time.Second)
	if got := f.podmanCalls("unpause"); len(got) != 1 {
		t.Fatalf("podman unpause %q when endLiveExports returned, want once", got)
	}
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v, want context.Canceled", err)
	}
	if err := f.p.liveSnapshot(context.Background()); !errors.Is(err, errLiveBusy) {
		t.Fatalf("a live snapshot after the exit: %v, want errLiveBusy", err)
	}
	if got := f.podmanCalls("pause"); len(got) != 1 {
		t.Fatalf("podman pause %q, want once", got)
	}
}

// Both export locks go once the container is resumed: a command into the
// Run, and another Run's live snapshot, do not wait for luxd to answer
// the report. The blobs are synced to disk after the container is
// resumed, never while the workload waits.
func TestLiveExportLocksEndWithThePause(t *testing.T) {
	f := liveFixture(t, time.Hour)
	f.holdReports(1)
	var syncedPaused []bool
	var mu sync.Mutex
	defer func(s func(*os.File) error) { fsync = s }(fsync)
	fsync = func(file *os.File) error {
		_, err := os.Stat(f.bin + ".paused")
		mu.Lock()
		syncedPaused = append(syncedPaused, err == nil)
		mu.Unlock()
		return file.Sync()
	}
	errc := make(chan error, 1)
	go func() { errc <- f.p.liveSnapshot(context.Background()) }()
	waitFor(t, "the live snapshot was not reported", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, fr := range f.held {
			if fr.Type == proto.MsgSnapshotLive {
				return true
			}
		}
		return false
	})
	locked := make(chan struct{})
	go func() { f.r.execLock("run1")(); close(locked) }()
	select {
	case <-locked:
	case <-time.After(5 * time.Second):
		t.Fatal("a command waits for luxd to answer the live report")
	}
	if !f.r.liveExport.TryLock() {
		t.Fatal("the host's live export lock is held until luxd answers")
	}
	f.r.liveExport.Unlock()
	f.ackHeld()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(syncedPaused) == 0 || slices.Contains(syncedPaused, true) {
		t.Fatalf("blob syncs paused? %v, want each after the unpause", syncedPaused)
	}
}

// A preemption reaches a live upload the pass has not started: the pass
// read the records before the exit snapshot was reported, and the exit
// blob goes before the live one.
func TestAnExitSnapshotGoesBeforeALiveUploadNotStarted(t *testing.T) {
	f := liveFixture(t, time.Hour)
	var mu sync.Mutex
	var puts []string
	blocked, unblock := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			http.NotFound(w, r)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		id := path.Base(r.URL.Path)
		if id == "blob-snap-exit-a" {
			close(blocked)
			<-unblock
		}
		mu.Lock()
		puts = append(puts, id)
		mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	f.r.api = newAPI(srv.URL, "token", "h1")
	runningRun(t, f, "run2")
	runningRun(t, f, "run3")
	exitA := exitSnapshotRecord(t, f, "run3", "snap-exit-a", 1)
	live := liveRecord(t, f, "run2", "snap-live", 2)
	passed := make(chan struct{})
	go func() { defer close(passed); f.r.uploads.pass(context.Background()) }()
	<-blocked
	exitB := exitSnapshotRecord(t, f, "run1", "snap-exit-b", 3)
	f.r.snapshotAcked("snap-exit-b", proto.Ack{})
	close(unblock)
	<-passed
	f.r.uploads.pass(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(puts, []string{exitA, exitB, live}) {
		t.Fatalf("uploaded %v, want %s, %s (exits) then %s (live)", puts, exitA, exitB, live)
	}
}

// A live snapshot a runner restart left unreported is reported first, as
// the loop starts.
func TestLiveSnapshotsResendAnUnreportedOne(t *testing.T) {
	f := liveFixture(t, time.Hour)
	liveRecord(t, f, "run1", "snap-live", time.Now().UnixMilli())
	f.r.updateRecord("snap-live", func(r *snapshotRecord) { r.Reported = false })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.p.liveSnapshots(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	waitFor(t, "the unreported live snapshot was not sent", func() bool { return len(f.liveReports(t)) == 1 })
	if r := f.liveReports(t); r[0].Manifest.SnapshotID != "snap-live" {
		t.Fatalf("sent %q, want snap-live", r[0].Manifest.SnapshotID)
	}
	waitFor(t, "not marked reported", func() bool {
		rec, err := f.r.readRecord("snap-live")
		return err == nil && rec.Reported
	})
}

// Two exports in a row that outlast the pause's bound end the placement's
// live snapshots, with a warning. In a row: any other export's outcome
// starts the count again; one put off exported nothing.
func TestTwoPauseTimeoutsInARowEndLiveSnapshots(t *testing.T) {
	timeout := fmt.Errorf("%w: slow", errLivePauseTimeout)
	busy := fmt.Errorf("%w: another Run", errLiveBusy)
	for name, c := range map[string]struct {
		outcomes []error
		off      bool
	}{
		"two in a row":            {[]error{timeout, timeout}, true},
		"put off between":         {[]error{timeout, busy, timeout}, true},
		"a success between":       {[]error{timeout, nil, timeout}, false},
		"a failure between":       {[]error{timeout, errors.New("export failed"), timeout}, false},
		"a cancellation between":  {[]error{timeout, context.Canceled, timeout}, false},
		"one":                     {[]error{timeout}, false},
		"failures without a time": {[]error{errors.New("a"), errors.New("b")}, false},
	} {
		t.Run(name, func(t *testing.T) {
			var n liveTimeouts
			off := false
			for _, err := range c.outcomes {
				off = n.note(err)
			}
			if off != c.off {
				t.Fatalf("live snapshots off: %v, want %v", off, c.off)
			}
		})
	}

	f := liveFixture(t, time.Hour)
	os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
	defer func(d time.Duration) { livePauseMax = d }(livePauseMax)
	livePauseMax = 100 * time.Millisecond
	f.p.mu.Lock()
	f.p.assign.LiveSnapshotSec = 1
	f.p.assign.Spec.Workload.Adapter = "generic"
	f.p.mu.Unlock()
	done := make(chan struct{})
	go func() { defer close(done); f.p.liveSnapshots(context.Background()) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("live snapshots went on after two exports in a row outlasted the pause's bound")
	}
	if n := len(f.podmanCalls("pause")); n != 2 {
		t.Fatalf("%d pauses, want 2", n)
	}
	waitFor(t, "no warning", func() bool {
		d := f.runEvent(proto.EvWarning)
		return d != nil && strings.Contains(fmt.Sprint(d["message"]), "live snapshots stopped")
	})
}

// State volumes too large to export within the pause's bound are not
// exported live: the loop says so once, and never pauses the workload.
func TestLiveSnapshotSkippedWhenTooLargeToExportPaused(t *testing.T) {
	defer func(r int64) { liveExportRate = r }(liveExportRate)
	liveExportRate = 1 // bytes a second: 300 bytes within the 5 minutes
	f := liveFixture(t, time.Hour)
	f.p.mu.Lock()
	f.p.lastDisk, f.p.lastState = 1000, 1000
	f.p.mu.Unlock()
	if why := f.p.liveSkip(true); why != liveTooLarge {
		t.Fatalf("skip %q, want %q", why, liveTooLarge)
	}
	// Only the state volumes are exported: not the writable layer, nor
	// ephemeral or nested-engine volumes.
	f.p.mu.Lock()
	f.p.lastState = 100
	f.p.mu.Unlock()
	if why := f.p.liveSkip(true); why != "" {
		t.Fatalf("skip %q with 100 bytes of state", why)
	}
	f.p.mu.Lock()
	f.p.lastState = 1000
	f.p.assign.LiveSnapshotSec = 1
	f.p.assign.Spec.Workload.Adapter = "generic"
	f.p.mu.Unlock()
	// Three of the loop's decisions, each a skip.
	decided := make(chan string, 16)
	defer func(h func(string)) { liveDecided = h }(liveDecided)
	liveDecided = func(why string) { decided <- why }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); f.p.liveSnapshots(ctx) }()
	for range 3 {
		select {
		case why := <-decided:
			if why != liveTooLarge {
				t.Fatalf("decided %q, want %q", why, liveTooLarge)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the loop made no decision")
		}
	}
	cancel()
	<-done
	waitFor(t, "no warning", func() bool { return f.runEvent(proto.EvWarning) != nil })
	if got := f.podmanCalls("pause"); len(got) != 0 {
		t.Fatalf("paused for a live snapshot too large to export: %q", got)
	}
	f.mu.Lock()
	warnings := 0
	for _, fr := range f.reports {
		var ev proto.RunEvent
		if fr.Type == proto.MsgRunEvent && json.Unmarshal(fr.Data, &ev) == nil && ev.Type == proto.EvWarning {
			warnings++
		}
	}
	f.mu.Unlock()
	if warnings != 1 {
		t.Fatalf("%d warnings, want 1", warnings)
	}
}

// The low-free-space guard: no live export while the host is under disk
// pressure, nor one whose blobs (at most the volumes' used bytes) would
// take the free space under the guard's low mark.
func TestLiveSnapshotLeavesTheDiskGuardsHeadroom(t *testing.T) {
	f := liveFixture(t, time.Hour)
	f.r.guard = &diskGuard{}
	if why := f.p.liveSkip(true); why != "" {
		t.Fatalf("skipped: %s", why)
	}
	f.r.guard.mu.Lock()
	f.r.guard.pressure = &proto.DiskPressure{}
	f.r.guard.mu.Unlock()
	if why := f.p.liveSkip(true); why != "the host is low on disk space" {
		t.Fatalf("under disk pressure: %q", why)
	}
	f.r.guard.mu.Lock()
	f.r.guard.pressure = nil
	f.r.guard.mu.Unlock()
	d, err := hoststat.ReadDisk(f.r.cfg.DataDir)
	if err != nil {
		t.Skip("no disk stats:", err)
	}
	const used = 256 << 20
	f.p.mu.Lock()
	f.p.lastDisk = used
	f.p.mu.Unlock()
	f.r.guard.lowFree = d.Free - used/2 // the export would go 128 MiB under it
	if why := f.p.liveSkip(true); why != "not enough free disk space for the export" {
		t.Fatalf("with the low mark %d of %d free and %d used: %q", f.r.guard.lowFree, d.Free, used, why)
	}
	f.r.guard.lowFree = d.Free - 2*used // 256 MiB over it
	if why := f.p.liveSkip(true); why != "" {
		t.Fatalf("with the low mark %d of %d free and %d used: %q", f.r.guard.lowFree, d.Free, used, why)
	}
}

// Live snapshots are jittered: Runs placed together do not export in step.
func TestLiveJitterVaries(t *testing.T) {
	seen := map[time.Duration]bool{}
	for range 100 {
		d := liveJitter(time.Minute)
		if d > time.Minute || d < 54*time.Second {
			t.Fatalf("jitter %s outside [54s, 1m]", d)
		}
		seen[d] = true
	}
	if len(seen) < 10 {
		t.Fatalf("%d distinct waits in 100, want them spread", len(seen))
	}
}

// A stop that ends a live export whose unpause then fails, every attempt,
// still ends the container: the stop waited for the export, found it
// frozen, and kills it, since podman stop is refused for a paused
// container.
func TestStopDuringAnExportWhoseUnpauseFails(t *testing.T) {
	f := liveFixture(t, time.Hour)
	os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
	writeFile(t, f.bin+".failunpause", "")
	writeFile(t, f.bin+".inspect.ctr-1", `[{"State": {"Status": "paused"}}]`)
	runner, shim := net.Pipe()
	t.Cleanup(func() { runner.Close(); shim.Close() })
	go func() { _, _ = io.Copy(io.Discard, shim) }()
	f.p.mu.Lock()
	f.p.shimConn, f.p.shimEnc = runner, json.NewEncoder(runner)
	f.p.cancelLive = func() {}
	f.p.mu.Unlock()
	errc := make(chan error, 1)
	go func() { errc <- f.p.liveSnapshot(context.Background()) }()
	waitFor(t, "the export did not start", func() bool { _, err := os.Stat(f.bin + ".exporting"); return err == nil })
	// As a stop frame does: the export ends at once, then requestStop.
	f.r.cancelLiveExport("run1", 1)
	f.p.requestStop(context.Background(), "stop")
	if err := <-errc; err == nil || !strings.Contains(err.Error(), "unpause") {
		t.Fatalf("export err %v, want the unpause's", err)
	}
	if !f.p.frozen.Load() {
		t.Fatal("not marked frozen")
	}
	waitFor(t, "the frozen container was not killed", func() bool { return len(f.podmanCalls("kill")) > 0 })
	if got := f.podmanCalls("kill"); !slices.Equal(got, []string{"kill -s KILL ctr-1"}) {
		t.Fatalf("podman kill %q, want one kill -s KILL", got)
	}
	if got := f.podmanCalls("stop"); len(got) != 0 {
		t.Fatalf("podman stop %q: refused for a paused container", got)
	}
}

// The same for a spot reclaim: a container left frozen is resumed and
// its shim told, as for any reclaim; one that cannot be resumed is killed
// at once, not at the reclaim's deadline.
func TestReclaimOfAFrozenContainer(t *testing.T) {
	t.Run("resumed", func(t *testing.T) {
		shortReclaim(t, time.Hour)
		g := newReclaimRig(t, false)
		p := g.running(t)
		shim := listenShim(t, filepath.Join(g.rt, "shim.sock"), p.dir)
		if err := p.dialShim(g.ctx); err != nil {
			t.Fatal(err)
		}
		writeFile(t, g.bin+".paused", "")
		p.frozen.Store(true)
		p.requestStop(g.ctx, stopSpotReclaim)
		eventually(t, "the resumed container's shim got no stop", func() bool { return len(shim.stops()) == 1 })
		if p.frozen.Load() {
			t.Fatal("still marked frozen once resumed")
		}
		if s := g.signals(); len(s) != 0 {
			t.Fatalf("signals %v: the shim stops a resumed container", s)
		}
	})
	t.Run("still paused", func(t *testing.T) {
		shortReclaim(t, time.Hour)
		g := newReclaimRig(t, false, "failunpause")
		p := g.running(t)
		writeFile(t, g.bin+".paused", "")
		p.frozen.Store(true)
		p.requestStop(g.ctx, stopSpotReclaim)
		eventually(t, "a frozen container was not killed at the reclaim", g.killed)
		if s := g.signals(); slices.Contains(s, "TERM") {
			t.Fatalf("signals %v: a TERM is never read by a frozen container", s)
		}
	})
}

// An interrupt ends a live export under way, as a stop does: it waits for
// the export, and must not wait up to the pause's bound. Only that Run's
// placement's: another Run's, or another placement's of the Run, goes on.
func TestStopsAndInterruptsEndOnlyTheirRunsExport(t *testing.T) {
	for _, c := range []struct {
		name   string
		frame  proto.Frame
		cancel bool
	}{
		{"interrupt", proto.Frame{Type: proto.MsgInterrupt, RunID: "run1", Epoch: 1}, true},
		{"stop", proto.Frame{Type: proto.MsgStop, RunID: "run1", Epoch: 1, Data: proto.Marshal(proto.StopRequest{Reason: "stop"})}, true},
		{"another Run's stop", proto.Frame{Type: proto.MsgStop, RunID: "run2", Epoch: 1, Data: proto.Marshal(proto.StopRequest{Reason: "stop"})}, false},
		{"another placement's interrupt", proto.Frame{Type: proto.MsgInterrupt, RunID: "run1", Epoch: 2}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := liveFixture(t, time.Hour)
			f.r.control = newSerialQueues()
			os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
			errc := make(chan error, 1)
			go func() { errc <- f.p.liveSnapshot(context.Background()) }()
			waitFor(t, "the export did not start", func() bool { _, err := os.Stat(f.bin + ".exporting"); return err == nil })
			f.r.conn.dispatch(context.Background(), c.frame)
			if !c.cancel {
				// Handled once the Run's queue has run it: still exporting.
				done := make(chan struct{})
				f.r.control.enqueue(c.frame.RunID, func() { close(done) })
				<-done
				select {
				case err := <-errc:
					t.Fatalf("the export ended (%v)", err)
				default:
				}
				f.release()
			}
			select {
			case err := <-errc:
				if c.cancel != errors.Is(err, context.Canceled) {
					t.Fatalf("err %v, cancelled want %v", err, c.cancel)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the export never ended")
			}
			// The stop goes on after the export ends: the Run's queue saves
			// its state and, with no shim, podman stops the container. Both
			// write in the fixture's directory, so they end before it goes.
			drained := make(chan struct{})
			f.r.control.enqueue(c.frame.RunID, func() { close(drained) })
			<-drained
			if c.frame.Type == proto.MsgStop && c.cancel {
				waitFor(t, "podman stop never ran", func() bool { return len(f.podmanCalls("stop")) > 0 })
			}
		})
	}
}

// Runner.Run, once its connection loop ends (SIGTERM), ends a live export
// under way and resumes its container before it returns.
func TestRunEndsLiveExportsOnExit(t *testing.T) {
	f := liveFixture(t, time.Hour)
	os.Remove(f.bin + ".fast." + volumeName("run1", "data"))
	f.r.cfg.ForcePoll = true
	f.r.cfg.UsageEvery, f.r.cfg.HostTTL = time.Hour, time.Hour
	f.r.control = newSerialQueues()
	// luxd, polled: the first poll says Run has reached its connection
	// loop; each is answered with an error, and Run polls again later.
	polled := make(chan struct{})
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(polled) })
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	f.r.api = newAPI(srv.URL, "token", "h1")
	errc := make(chan error, 1)
	go func() { errc <- f.p.liveSnapshot(context.Background()) }()
	waitFor(t, "the export did not start", func() bool { _, err := os.Stat(f.bin + ".exporting"); return err == nil })
	ctx, cancel := context.WithCancel(context.Background())
	ran := make(chan error, 1)
	go func() { ran <- f.r.Run(ctx) }()
	select {
	case <-polled:
	case <-time.After(20 * time.Second):
		t.Fatal("Run never polled luxd")
	}
	cancel()
	select {
	case err := <-ran:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Run did not return")
	}
	if got := f.podmanCalls("unpause"); len(got) != 1 {
		t.Fatalf("podman unpause %q when Run returned, want once; podman:\n%s", got, f.podmanLog())
	}
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("export err %v, want context.Canceled", err)
	}
}

// The live snapshots' size bound counts the state volumes alone: not the
// writable layer, ephemeral or nested-engine volumes (no snapshot holds
// them), and is unknown while a state volume's probe fails.
func TestLiveSizeCountsStateVolumesOnly(t *testing.T) {
	f := liveFixture(t, time.Hour)
	state, eph := t.TempDir(), t.TempDir()
	writeFile(t, filepath.Join(state, "a"), strings.Repeat("s", 3000))
	writeFile(t, filepath.Join(eph, "b"), strings.Repeat("e", 50000))
	f.r.mounts.Store(volumeName("run1", "data"), state)
	f.r.mounts.Store("lux-run1--nested", eph)
	f.p.mu.Lock()
	f.p.state.EngineVolumes = []volumeRef{{Name: "nested", Volume: "lux-run1--nested", Path: "/var/lib/containers", Kind: "ephemeral"}}
	f.p.mu.Unlock()
	f.p.sampleSlow(context.Background())
	f.p.mu.Lock()
	got := f.p.lastState
	f.p.mu.Unlock()
	if got < 3000 || got >= 50000 {
		t.Fatalf("state bytes %d, want the state volume's 3000 (not the ephemeral volume's)", got)
	}
	// A second state volume's probe fails: the first's bytes alone are
	// not the state's size.
	f.p.mu.Lock()
	f.p.state.Volumes = append(f.p.state.Volumes, volumeRef{Name: "gone", Volume: "lux-run1-gone", Path: "/gone", Kind: "state"})
	f.p.mu.Unlock()
	f.p.sampleSlow(context.Background())
	f.p.mu.Lock()
	got = f.p.lastState
	f.p.mu.Unlock()
	if got != 0 {
		t.Fatalf("state bytes %d after a failed state probe, want 0 (unknown)", got)
	}
}
