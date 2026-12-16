package server

import (
	"context"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
)

// liveR1 is a live snapshot of r1's placement 1: one volume, its blob id
// derived from the snapshot's, with session.
func liveR1(id, session string) proto.SnapshotLive {
	return proto.SnapshotLive{Manifest: proto.Manifest{SnapshotID: id, RunID: "r1", Epoch: 1, SessionID: session,
		Volumes: []proto.VolumeSnapshot{{Name: "work", Path: "/work", BlobID: "b-" + id, Size: 10, SHA256: "sha-" + id}}}}
}

func reportLive(t *testing.T, s *Server, hostID string, epoch int, sl proto.SnapshotLive) proto.Frame {
	t.Helper()
	return s.handleReport(context.Background(), hostID, proto.Frame{Type: proto.MsgSnapshotLive, ID: 7, RunID: "r1", Epoch: epoch,
		Data: proto.Marshal(sl)})
}

// uploadLive records the upload of a live snapshot's volume blob, as the
// upload route does.
func uploadLive(t *testing.T, s *Server, epoch int, id string) {
	t.Helper()
	if err := s.blobUploaded(context.Background(), &runnerBlob{id: "b-" + id, tenantID: "t1", runID: "r1", epoch: epoch, kind: "volume"}); err != nil {
		t.Fatal(err)
	}
}

func r1Snapshot(t *testing.T, s *Server) (snap, session string) {
	t.Helper()
	var id *string
	systemScan(t, s, `SELECT snapshot_id, session_id FROM runs WHERE id = 'r1'`, nil, &id, &session)
	if id != nil {
		snap = *id
	}
	return snap, session
}

// A live snapshot is recorded as reported (live, no host copy), becomes the
// Run's snapshot only once uploaded, with its session, and gives way to
// the placement's exit snapshot: a later live one never replaces that.
func TestLiveSnapshotBecomesTheRunsOnceUploaded(t *testing.T) {
	s, ctx := policyFixture(t, "")
	if got := reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-1")); got.Type != proto.MsgAck || ackRefused(t, got) {
		t.Fatalf("live report: %s %s", got.Type, got.Data)
	}
	var live, hostCopy, uploaded bool
	systemScan(t, s, `SELECT live, host_copy, uploaded FROM snapshots WHERE id = 'snapL1'`, nil, &live, &hostCopy, &uploaded)
	if !live || hostCopy || uploaded {
		t.Fatalf("live %v host_copy %v uploaded %v; want live, no host copy, not uploaded", live, hostCopy, uploaded)
	}
	if snap, _ := r1Snapshot(t, s); snap != "" {
		t.Fatalf("the Run's snapshot is %q before the live one is uploaded", snap)
	}
	// The same report again (a runner that lost the ack) is accepted.
	if got := reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-1")); got.Type != proto.MsgAck || ackRefused(t, got) {
		t.Fatalf("redelivered live report: %s %s", got.Type, got.Data)
	}
	uploadLive(t, s, 1, "snapL1")
	if snap, session := r1Snapshot(t, s); snap != "snapL1" || session != "sess-1" {
		t.Fatalf("Run snapshot %q session %q, want snapL1 sess-1", snap, session)
	}
	// A newer one replaces it; the older one is superseded.
	reportLive(t, s, "h1", 1, liveR1("snapL2", "sess-2"))
	uploadLive(t, s, 1, "snapL2")
	var superseded bool
	systemScan(t, s, `SELECT snapshots_superseded FROM runs WHERE id = 'r1'`, nil, &superseded)
	if snap, session := r1Snapshot(t, s); snap != "snapL2" || session != "sess-2" || !superseded {
		t.Fatalf("Run snapshot %q session %q superseded %v, want snapL2 sess-2 true", snap, session, superseded)
	}
	// The exit snapshot is the Run's from then on, uploaded or not.
	exitR1(t, s)
	if snap, _ := r1Snapshot(t, s); snap != "snapR1" {
		t.Fatalf("Run snapshot %q after the exit snapshot, want snapR1", snap)
	}
	execSQL(t, s, ctx, `UPDATE runs SET state = 'running' WHERE id = 'r1'`)
	reportLive(t, s, "h1", 1, liveR1("snapL3", "sess-3"))
	uploadLive(t, s, 1, "snapL3")
	if snap, _ := r1Snapshot(t, s); snap != "snapR1" {
		t.Fatalf("a live snapshot replaced the exit snapshot: %q", snap)
	}
	var events int
	systemScan(t, s, `SELECT count(*) FROM run_events WHERE run_id = 'r1' AND type = 'snapshot.live'`, nil, &events)
	if events != 3 {
		t.Errorf("%d snapshot.live events, want 3 (a redelivery adds none)", events)
	}
}

// A live report that does not match the Run is refused, and nothing of it
// recorded: another Run's id, a reused snapshot id with other contents, a
// blob of another snapshot, or a move marker (only an exit snapshot has).
func TestLiveSnapshotRefusals(t *testing.T) {
	cases := map[string]func(*proto.SnapshotLive){
		"other run":    func(sl *proto.SnapshotLive) { sl.Manifest.RunID = "r2" },
		"other epoch":  func(sl *proto.SnapshotLive) { sl.Manifest.Epoch = 2 },
		"no volumes":   func(sl *proto.SnapshotLive) { sl.Manifest.Volumes = nil },
		"move marker":  func(sl *proto.SnapshotLive) { sl.Manifest.MoveStop = "preempt" },
		"reused id":    func(sl *proto.SnapshotLive) { sl.Manifest.SnapshotID = "snapR1" },
		"foreign blob": func(sl *proto.SnapshotLive) { sl.Manifest.Volumes[0].BlobID = "b-r1-vol" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			s, _ := policyFixture(t, "")
			snapshotR1(t, s)
			sl := liveR1("snapL1", "sess-1")
			change(&sl)
			if got := reportLive(t, s, "h1", 1, sl); got.Type != proto.MsgAck || !ackRefused(t, got) {
				t.Fatalf("got %s %s, want a refusing ack", got.Type, got.Data)
			}
			var n int
			systemScan(t, s, `SELECT count(*) FROM snapshots WHERE live`, nil, &n)
			if n != 0 {
				t.Fatalf("%d live snapshots recorded", n)
			}
		})
	}
}

// A live report from a placement that is no longer the Run's current one
// is stale: its placement was fenced off.
func TestLiveSnapshotFencedToTheCurrentPlacement(t *testing.T) {
	s, ctx := policyFixture(t, "")
	execSQL(t, s, ctx, `UPDATE runs SET current_epoch = 2 WHERE id = 'r1'`)
	if got := reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-1")); got.Type != proto.MsgNack {
		t.Fatalf("got %s %s, want a stale nack", got.Type, got.Data)
	}
}

// Live snapshots are asked of placements on spot hosts (or every host),
// for Runs that are resumed from their state.
func TestLiveSnapshotSec(t *testing.T) {
	withState := spec.RunSpec{Volumes: []spec.Volume{{Name: "work", Path: "/work", Kind: "state"}}}
	cases := []struct {
		name   string
		every  time.Duration
		hosts  string
		market string
		mod    func(*spec.RunSpec)
		want   int64
	}{
		{"spot host", 15 * time.Minute, "", MarketSpot, nil, 900},
		{"on-demand host", 15 * time.Minute, "", "on-demand", nil, 0},
		{"static host", 15 * time.Minute, LiveSnapshotsOnSpot, "", nil, 0},
		{"every host", 15 * time.Minute, LiveSnapshotsOnAll, "", nil, 900},
		{"off", 0, LiveSnapshotsOnAll, MarketSpot, nil, 0},
		{"manual", time.Minute, "", MarketSpot, func(s *spec.RunSpec) { s.ResumePolicy = spec.ResumeManual }, 60},
		{"restart", time.Minute, "", MarketSpot, func(s *spec.RunSpec) { s.ResumePolicy = spec.ResumeRestart }, 0},
		{"transient", time.Minute, "", MarketSpot, func(s *spec.RunSpec) { s.ResumePolicy = spec.ResumeTransient }, 0},
		{"never", time.Minute, "", MarketSpot, func(s *spec.RunSpec) { s.ResumePolicy = spec.ResumeNever }, 0},
		{"spot run", time.Minute, "", MarketSpot, func(s *spec.RunSpec) { s.Spot = true }, 0},
		{"no state volume", time.Minute, "", MarketSpot, func(s *spec.RunSpec) { s.Volumes[0].Kind = "ephemeral" }, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := &Server{cfg: Config{LiveSnapshotEvery: c.every, LiveSnapshotHosts: c.hosts}}
			sp := withState
			sp.Volumes = []spec.Volume{withState.Volumes[0]}
			if c.mod != nil {
				c.mod(&sp)
			}
			if got := s.liveSnapshotSec(pendingRun{Spec: sp}, &candidateHost{Market: c.market}); got != c.want {
				t.Fatalf("%d seconds, want %d", got, c.want)
			}
		})
	}
}

// The scenario of a spot reclaim: the placement took live snapshots, then
// its host went (its exit snapshot never finished) mid-move. The Run
// resumes from the newest uploaded live snapshot, with its session, not
// from empty volumes.
func TestPreemptedRunResumesFromItsLiveSnapshot(t *testing.T) {
	for _, trigger := range []string{"lease", "host"} {
		t.Run(trigger, func(t *testing.T) {
			s, ctx := policyFixture(t, "")
			execSQL(t, s, ctx, `UPDATE hosts SET market = 'spot' WHERE id = 'h1'`)
			reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-1"))
			uploadLive(t, s, 1, "snapL1")
			// A newer one never finished uploading: it went with the host.
			reportLive(t, s, "h1", 1, liveR1("snapL2", "sess-1"))
			if err := moveStops["preempt"](t, s); err != nil {
				t.Fatal(err)
			}
			reapInterruptedMove(t, s, ctx, trigger)
			for range 2 {
				if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
					t.Fatal(err)
				}
			}
			a := assignOf(t, s, 2)
			if a.Resume == nil || a.Resume.Snapshot == nil || a.Resume.Snapshot.SnapshotID != "snapL1" || a.Resume.SessionID != "sess-1" {
				t.Fatalf("resumed with %+v, want snapL1 and sess-1", a.Resume)
			}
		})
	}
}

// A Run whose snapshot was lost with its host before its upload finished
// falls back to its newest uploaded one, with that one's session, rather
// than ending lost; with none, it ends lost as before.
func TestSnapshotUnavailableFallsBackToUploaded(t *testing.T) {
	s, ctx := policyFixture(t, "")
	reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-live"))
	uploadLive(t, s, 1, "snapL1")
	// The exit snapshot (session sess-1) is the Run's, but its host is
	// gone before it uploaded.
	exitR1(t, s)
	if snap, _ := r1Snapshot(t, s); snap != "snapR1" {
		t.Fatalf("Run snapshot %q, want snapR1", snap)
	}
	execSQL(t, s, ctx, `UPDATE snapshots SET available = false WHERE id = 'snapR1'`)
	execSQL(t, s, ctx, `UPDATE runs SET state = 'resuming', updated_at = now() - interval '1 hour' WHERE id = 'r1'`)
	for range 2 {
		if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
			t.Fatal(err)
		}
	}
	var fallback map[string]any
	systemScan(t, s, `SELECT data FROM run_events WHERE run_id = 'r1' AND type = 'snapshot.fallback'`, nil, &fallback)
	if fallback["snapshotId"] != "snapL1" || fallback["from"] != "snapR1" || fallback["reason"] != snapshotLostReason {
		t.Fatalf("snapshot.fallback %v", fallback)
	}
	a := assignOf(t, s, 2)
	if a.Resume == nil || a.Resume.Snapshot == nil || a.Resume.Snapshot.SnapshotID != "snapL1" || a.Resume.SessionID != "sess-live" {
		t.Fatalf("resumed with %+v, want snapL1 and sess-live", a.Resume)
	}
}

// A lost session (the adapter could not resume it) is no longer the Run's,
// unless the Run has moved on to another one already.
func TestSessionLostClearsTheRunsSession(t *testing.T) {
	for _, c := range []struct{ current, lost, want string }{
		{"sess-1", "sess-1", ""},
		{"sess-2", "sess-1", "sess-2"},
	} {
		s, ctx := policyFixture(t, "")
		execSQL(t, s, ctx, `UPDATE runs SET session_id = $1 WHERE id = 'r1'`, c.current)
		f := proto.Frame{Type: proto.MsgRunEvent, ID: 9, RunID: "r1", Epoch: 1,
			Data: proto.Marshal(proto.RunEvent{Type: proto.RunEvSessionLost, Data: map[string]any{"sessionId": c.lost}})}
		if got := s.handleReport(ctx, "h1", f); got.Type != proto.MsgAck {
			t.Fatalf("report: %s %s", got.Type, got.Data)
		}
		if _, session := r1Snapshot(t, s); session != c.want {
			t.Errorf("current %s, lost %s: session %q, want %q", c.current, c.lost, session, c.want)
		}
	}
}
