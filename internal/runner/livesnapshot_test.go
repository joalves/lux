package runner

import (
	"context"
	"encoding/json"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
)

// liveFixture is finishFixture's placement running, as supervise leaves
// it, with live snapshots every interval and exports that return at once.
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
	f.p.liveIdle, f.p.liveBusy = make(chan struct{}, 1), make(chan struct{}, 1)
	f.p.mu.Unlock()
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

// A refused live report has its files deleted, never uploaded.
func TestLiveSnapshotRefusedIsDeleted(t *testing.T) {
	f := liveFixture(t, time.Hour)
	f.mu.Lock()
	f.refuse = map[string]bool{proto.MsgSnapshotLive: true}
	f.mu.Unlock()
	if err := f.p.liveSnapshot(context.Background()); err == nil {
		t.Fatal("a refused live snapshot succeeded")
	}
	if recs := f.r.snapshotRecords(); len(recs) != 0 {
		t.Fatalf("records left: %v", recs)
	}
	f.r.uploads.pass(context.Background())
	if len(f.uploaded) != 0 {
		t.Fatalf("uploaded %v", f.uploaded)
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

// One live snapshot at a time: while one is still on the host (its upload
// pending), the next is skipped.
func TestLiveSnapshotSkippedWhileOneIsUploading(t *testing.T) {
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
}

// A live record left unacknowledged (a runner restart, a stop mid-report)
// is reported before the exit snapshot, so its blobs are uploaded and
// deleted rather than kept on the host.
func TestFinishReportsAnUnacknowledgedLiveSnapshot(t *testing.T) {
	f := liveFixture(t, time.Hour)
	blob := "blob-live"
	writeFile(t, f.r.blobPath(blob), "x")
	m := &proto.Manifest{SnapshotID: "snap-live", RunID: "run1", Epoch: 1,
		Volumes: []proto.VolumeSnapshot{{Name: "data", Path: "/data", BlobID: blob, Size: 1}}}
	if err := f.r.saveSnapshotRecord("snap-live", &snapshotRecord{RunID: "run1", Epoch: 1, Created: time.Now().UnixMilli(),
		Discard: true, Live: m, Uploads: []pendingUpload{{BlobID: blob, Path: f.r.blobPath(blob), Size: 1}}}); err != nil {
		t.Fatal(err)
	}
	f.release()
	f.exitedAsSupervised(context.Background())
	if !f.p.waitDone(10 * time.Second) {
		t.Fatal("the placement did not end")
	}
	if got := f.types(); len(got) < 3 || got[0] != proto.MsgSnapshotLive || got[1] != proto.MsgSnapshotDone {
		t.Fatalf("reports %v, want snapshot.live before snapshot.done", got)
	}
	f.r.uploads.pass(context.Background())
	if _, err := f.r.readRecord("snap-live"); !os.IsNotExist(err) {
		t.Errorf("the live record is still on the host (%v)", err)
	}
}
