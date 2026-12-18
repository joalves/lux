package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/blob"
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
	f := useFakeS3(t, s)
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
	// A newer one replaces it, and the older one is deleted, S3 too.
	reportLive(t, s, "h1", 1, liveR1("snapL2", "sess-2"))
	uploadLive(t, s, 1, "snapL2")
	if snap, session := r1Snapshot(t, s); snap != "snapL2" || session != "sess-2" {
		t.Fatalf("Run snapshot %q session %q, want snapL2 sess-2", snap, session)
	}
	if err := s.reapSuperseded(ctx); err != nil {
		t.Fatal(err)
	}
	if snapshotAvailable(t, s, "snapL1") || blobLocation(t, s, "b-snapL1") != "deleted" || !slices.Equal(f.Deleted(), []string{blob.Key("t1", "r1", "b-snapL1")}) {
		t.Fatalf("snapL1 available %v, blob %s, S3 deletes %v: want it reaped", snapshotAvailable(t, s, "snapL1"),
			blobLocation(t, s, "b-snapL1"), f.Deleted())
	}
	if !snapshotAvailable(t, s, "snapL2") || blobLocation(t, s, "b-snapL2") != "s3" {
		t.Fatalf("snapL2 available %v, blob %s: want kept", snapshotAvailable(t, s, "snapL2"), blobLocation(t, s, "b-snapL2"))
	}
	// The exit snapshot is the Run's from then on, uploaded or not.
	exitR1(t, s)
	if snap, _ := r1Snapshot(t, s); snap != "snapR1" {
		t.Fatalf("Run snapshot %q after the exit snapshot, want snapR1", snap)
	}
	var events int
	systemScan(t, s, `SELECT count(*) FROM run_events WHERE run_id = 'r1' AND type = 'snapshot.live'`, nil, &events)
	if events != 2 {
		t.Errorf("%d snapshot.live events, want 2 (a redelivery adds none)", events)
	}
}

// A live snapshot becomes the Run's only while the placement that took it
// runs: not once it is lost or stopping, nor once the Run has been given a
// snapshot (resume --from-snapshot, a fallback), nor over its exit
// snapshot, recorded or refused. Nor does it replace a newer one.
func TestLiveSnapshotPromotionIsFenced(t *testing.T) {
	cases := map[string]func(t *testing.T, s *Server, ctx context.Context){
		// Márcio's repro: h1 finishes the upload after its placement was
		// lost and a person resumed the Run from s0.
		"lost, then resumed from a snapshot": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `INSERT INTO snapshots (id, tenant_id, run_id, placement_id, epoch, manifest, uploaded)
				VALUES ('s0', 't1', 'r1', 'p1', 1, '{"volumes": []}', true)`)
			execSQL(t, s, ctx, `UPDATE snapshots SET created_at = now() - interval '3 days' WHERE id = 's0'`)
			execSQL(t, s, ctx, `UPDATE placements SET state = 'lost' WHERE id = 'p1'`)
			execSQL(t, s, ctx, `UPDATE runs SET state = 'resuming', snapshot_id = 's0' WHERE id = 'r1'`)
		},
		"lost": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE placements SET state = 'lost' WHERE id = 'p1'`)
		},
		"exited": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE placements SET state = 'exited' WHERE id = 'p1'`)
		},
		"stop requested": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE placements SET stop_requested_at = now() WHERE id = 'p1'`)
		},
		"run stopping": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE runs SET state = 'stopping' WHERE id = 'r1'`)
		},
		"run resuming": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE runs SET state = 'resuming' WHERE id = 'r1'`)
		},
		"run terminated": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE runs SET state = 'terminated' WHERE id = 'r1'`)
		},
		"a later placement": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE runs SET current_epoch = 2 WHERE id = 'r1'`)
		},
		"exit snapshot refused": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE placements SET snapshot_refused = true WHERE id = 'p1'`)
		},
		"exit snapshot recorded": func(t *testing.T, s *Server, ctx context.Context) {
			snapshotR1(t, s)
		},
	}
	// The exit snapshot's own blob uploads while its placement still reads
	// as running (a workload that ended by itself, its status report not
	// yet in): an uploaded live snapshot of that placement does not
	// replace it.
	t.Run("the exit snapshot's upload", func(t *testing.T) {
		s, ctx := policyFixture(t, "")
		reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-live"))
		uploadLive(t, s, 1, "snapL1")
		snapshotR1(t, s)
		if err := s.blobUploaded(ctx, &runnerBlob{id: "b-r1-vol", tenantID: "t1", runID: "r1", epoch: 1, kind: "volume"}); err != nil {
			t.Fatal(err)
		}
		if snap, session := r1Snapshot(t, s); snap != "snapR1" || session != "sess-1" {
			t.Fatalf("Run snapshot %q session %q, want snapR1 sess-1", snap, session)
		}
	})
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			s, ctx := policyFixture(t, "")
			useFakeS3(t, s)
			if got := reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-live")); got.Type != proto.MsgAck || ackRefused(t, got) {
				t.Fatalf("live report: %s %s", got.Type, got.Data)
			}
			change(t, s, ctx)
			before, beforeSession := r1Snapshot(t, s)
			// The upload finishes late; one luxd gave up on (the exit
			// snapshot's report deleted it) is answered 410.
			err := s.blobUploaded(ctx, &runnerBlob{id: "b-snapL1", tenantID: "t1", runID: "r1", epoch: 1, kind: "volume"})
			var he *HTTPError
			if err != nil && !(errors.As(err, &he) && he.Status == http.StatusGone) {
				t.Fatal(err)
			}
			if snap, session := r1Snapshot(t, s); snap != before || session != beforeSession {
				t.Fatalf("Run snapshot %q session %q, want %q %q (unchanged)", snap, session, before, beforeSession)
			}
		})
	}
	// Uploads finishing out of order: an older one never replaces a newer.
	t.Run("an older one uploaded last", func(t *testing.T) {
		s, ctx := policyFixture(t, "")
		reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-1"))
		reportLive(t, s, "h1", 1, liveR1("snapL2", "sess-2"))
		execSQL(t, s, ctx, `UPDATE snapshots SET created_at = created_at - interval '1 minute' WHERE id = 'snapL1'`)
		uploadLive(t, s, 1, "snapL2")
		uploadLive(t, s, 1, "snapL1")
		if snap, session := r1Snapshot(t, s); snap != "snapL2" || session != "sess-2" {
			t.Fatalf("Run snapshot %q session %q, want snapL2 sess-2", snap, session)
		}
	})
	// And the positive case: a running placement's replaces the snapshot it
	// started from.
	t.Run("running", func(t *testing.T) {
		s, ctx := policyFixture(t, "")
		execSQL(t, s, ctx, `INSERT INTO snapshots (id, tenant_id, run_id, placement_id, epoch, manifest, uploaded)
			VALUES ('s0', 't1', 'r1', 'p1', 0, '{"volumes": []}', true)`)
		execSQL(t, s, ctx, `UPDATE runs SET snapshot_id = 's0' WHERE id = 'r1'`)
		reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-live"))
		uploadLive(t, s, 1, "snapL1")
		if snap, session := r1Snapshot(t, s); snap != "snapL1" || session != "sess-live" {
			t.Fatalf("Run snapshot %q session %q, want snapL1 sess-live", snap, session)
		}
	})
}

// A live report from a placement that is stopping, or has reported its
// exit snapshot, is refused (its files deleted, never uploaded): it can no
// longer become the Run's.
func TestLiveSnapshotRefusedOnceThePlacementEnds(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, s *Server, ctx context.Context){
		"stop requested": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE placements SET stop_requested_at = now() WHERE id = 'p1'`)
		},
		"stopping": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE placements SET state = 'stopping' WHERE id = 'p1'`)
		},
		"exit snapshot recorded": func(t *testing.T, s *Server, ctx context.Context) { snapshotR1(t, s) },
		"exit snapshot refused": func(t *testing.T, s *Server, ctx context.Context) {
			execSQL(t, s, ctx, `UPDATE placements SET snapshot_refused = true WHERE id = 'p1'`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, ctx := policyFixture(t, "")
			change(t, s, ctx)
			if got := reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-1")); got.Type != proto.MsgAck || !ackRefused(t, got) {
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

// Once the exit snapshot is reported, the placement's live snapshots not
// yet uploaded are given up: their blobs are deleted (an upload under way
// is answered 410), and they are unavailable. Uploaded ones are reaped as
// superseded.
func TestExitSnapshotDropsPendingLiveSnapshots(t *testing.T) {
	s, ctx := policyFixture(t, "")
	reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-1"))
	uploadLive(t, s, 1, "snapL1")
	reportLive(t, s, "h1", 1, liveR1("snapL2", "sess-1"))
	exitR1(t, s)
	if snapshotAvailable(t, s, "snapL2") || blobLocation(t, s, "b-snapL2") != "deleted" {
		t.Fatalf("snapL2 available %v, blob %s: want given up", snapshotAvailable(t, s, "snapL2"), blobLocation(t, s, "b-snapL2"))
	}
	if !snapshotAvailable(t, s, "snapL1") || blobLocation(t, s, "b-snapL1") != "s3" {
		t.Fatalf("snapL1 available %v, blob %s: want kept until reaped", snapshotAvailable(t, s, "snapL1"), blobLocation(t, s, "b-snapL1"))
	}
	// Its host no longer holds a blob it owes luxd.
	var pending bool
	systemScan(t, s, `SELECT EXISTS (SELECT 1 FROM blobs WHERE host_id = 'h1' AND location = 'host' AND kind = 'volume' AND id LIKE 'b-snapL%')`, nil, &pending)
	if pending {
		t.Fatal("a dropped live snapshot's blob is still owed by its host")
	}
	// An upload that was under way is answered 410 (the runner counts it
	// done), and the Run's snapshot is unchanged.
	f := useFakeS3(t, s)
	err := s.blobUploaded(ctx, &runnerBlob{id: "b-snapL2", tenantID: "t1", runID: "r1", epoch: 1, kind: "volume"})
	var he *HTTPError
	if !errors.As(err, &he) || he.Status != http.StatusGone {
		t.Fatalf("late upload: %v, want 410", err)
	}
	if !slices.Equal(f.Deleted(), []string{blob.Key("t1", "r1", "b-snapL2")}) {
		t.Fatalf("S3 deletes %v, want the late upload's object", f.Deleted())
	}
	if snap, _ := r1Snapshot(t, s); snap != "snapR1" {
		t.Fatalf("Run snapshot %q, want snapR1", snap)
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
			// The agent went on to a newer session after snapL1: the
			// restored state does not hold it, so the snapshot's decides.
			execSQL(t, s, ctx, `UPDATE runs SET session_id = 'sess-2' WHERE id = 'r1'`)
			for range 2 {
				if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
					t.Fatal(err)
				}
			}
			a := assignOf(t, s, 2)
			if a.Resume == nil || a.Resume.Snapshot == nil || a.Resume.Snapshot.SnapshotID != "snapL1" || a.Resume.SessionID != "sess-1" {
				t.Fatalf("resumed with %+v, want snapL1 and sess-1", a.Resume)
			}
			if _, session := r1Snapshot(t, s); session != "sess-1" {
				t.Fatalf("Run session %q, want sess-1", session)
			}
		})
	}
}

// A live snapshot's session is not resumed once it was found lost after
// that snapshot (session.lost): its transcript is not there either, so the
// Run's own (cleared, or the new one) stands, and the recovery is not
// repeated on every later placement.
func TestLiveSnapshotSessionNotRestoredOnceLost(t *testing.T) {
	for _, c := range []struct {
		name   string
		lostAt string
		want   string
	}{
		{"lost after the snapshot", "now() + interval '1 minute'", ""},
		{"lost before the snapshot", "now() - interval '1 hour'", "sess-1"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, ctx := policyFixture(t, "")
			execSQL(t, s, ctx, `UPDATE hosts SET market = 'spot' WHERE id = 'h1'`)
			reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-1"))
			uploadLive(t, s, 1, "snapL1")
			execSQL(t, s, ctx, `INSERT INTO run_events (tenant_id, run_id, epoch, type, data, created_at)
				VALUES ('t1', 'r1', 1, 'session.lost', '{"sessionId": "sess-1"}', `+c.lostAt+`)`)
			execSQL(t, s, ctx, `UPDATE runs SET session_id = '' WHERE id = 'r1'`)
			if err := moveStops["preempt"](t, s); err != nil {
				t.Fatal(err)
			}
			reapInterruptedMove(t, s, ctx, "lease")
			for range 2 {
				if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
					t.Fatal(err)
				}
			}
			a := assignOf(t, s, 2)
			if a.Resume == nil || a.Resume.Snapshot == nil || a.Resume.Snapshot.SnapshotID != "snapL1" {
				t.Fatalf("resumed with %+v, want snapL1", a.Resume)
			}
			if a.Resume.SessionID != c.want {
				t.Fatalf("resumed session %q, want %q", a.Resume.SessionID, c.want)
			}
		})
	}
}

// lostExitSnapshot is r1 (resumePolicy policy) after its placement took
// live snapshots snapL0, then snapL1 (session liveSession), uploaded, then its exit
// snapshot snapR1, lost with its host before its upload finished; with
// an older epoch's uploaded exit snapshot s0 too, which is never a
// fallback. The Run waits to resume.
func lostExitSnapshot(t *testing.T, policy, liveSession string) (*Server, context.Context) {
	t.Helper()
	s, ctx := policyFixture(t, policy)
	execSQL(t, s, ctx, `INSERT INTO placements (id, tenant_id, run_id, host_id, epoch, state) VALUES ('p0', 't1', 'r1', 'h1', 0, 'exited')`)
	execSQL(t, s, ctx, `INSERT INTO snapshots (id, tenant_id, run_id, placement_id, epoch, manifest, uploaded, created_at)
		VALUES ('s0', 't1', 'r1', 'p0', 0, '{"volumes": [], "sessionId": "sess-0"}', true, now() - interval '3 days')`)
	// An older live snapshot of the placement too: the newest is chosen.
	reportLive(t, s, "h1", 1, liveR1("snapL0", "sess-old"))
	uploadLive(t, s, 1, "snapL0")
	execSQL(t, s, ctx, `UPDATE snapshots SET created_at = now() - interval '20 minutes' WHERE id = 'snapL0'`)
	reportLive(t, s, "h1", 1, liveR1("snapL1", liveSession))
	uploadLive(t, s, 1, "snapL1")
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
	return s, ctx
}

// An auto Run whose snapshot was lost with its host before its upload
// finished falls back to the same placement's newest uploaded live
// snapshot, with that one's session, rather than ending lost.
func TestSnapshotUnavailableFallsBackToTheLiveSnapshot(t *testing.T) {
	for _, policy := range []string{"", spec.ResumeAuto} {
		t.Run("policy "+policy, func(t *testing.T) {
			s, _ := lostExitSnapshot(t, policy, "sess-live")
			var fallback map[string]any
			systemScan(t, s, `SELECT data FROM run_events WHERE run_id = 'r1' AND type = 'snapshot.fallback'`, nil, &fallback)
			if fallback["snapshotId"] != "snapL1" || fallback["from"] != "snapR1" || fallback["reason"] != snapshotLostReason {
				t.Fatalf("snapshot.fallback %v", fallback)
			}
			a := assignOf(t, s, 2)
			if a.Resume == nil || a.Resume.Snapshot == nil || a.Resume.Snapshot.SnapshotID != "snapL1" || a.Resume.SessionID != "sess-live" {
				t.Fatalf("resumed with %+v, want snapL1 and sess-live", a.Resume)
			}
		})
	}
	// A live snapshot without a session: none is resumed, not the Run's
	// (sess-1, newer than what the snapshot holds).
	t.Run("no session", func(t *testing.T) {
		s, _ := lostExitSnapshot(t, "", "")
		a := assignOf(t, s, 2)
		if a.Resume == nil || a.Resume.Snapshot == nil || a.Resume.Snapshot.SnapshotID != "snapL1" || a.Resume.SessionID != "" {
			t.Fatalf("resumed with %+v, want snapL1 and no session", a.Resume)
		}
		if _, session := r1Snapshot(t, s); session != "" {
			t.Fatalf("Run session %q, want none", session)
		}
	})
}

// Nothing else is a fallback: not under manual or transient (a person
// decides), not an older placement's snapshot (s0), not a live snapshot
// much older than the one lost. The Run ends lost, as before.
func TestSnapshotUnavailableEndsLostWithoutAFallback(t *testing.T) {
	wantLost := func(t *testing.T, s *Server) {
		t.Helper()
		var state, snap string
		systemScan(t, s, `SELECT state, coalesce(snapshot_id, '') FROM runs WHERE id = 'r1'`, nil, &state, &snap)
		if state != StateLost && state != StateTerminated {
			t.Fatalf("Run %s with snapshot %s, want lost (or terminated)", state, snap)
		}
		if snap != "snapR1" {
			t.Fatalf("Run snapshot %s, want snapR1 (unchanged)", snap)
		}
		var n int
		systemScan(t, s, `SELECT count(*) FROM run_events WHERE run_id = 'r1' AND type = 'snapshot.fallback'`, nil, &n)
		if n != 0 {
			t.Fatalf("%d snapshot.fallback events", n)
		}
	}
	for _, policy := range []string{spec.ResumeManual, spec.ResumeTransient} {
		t.Run(policy, func(t *testing.T) {
			s, _ := lostExitSnapshot(t, policy, "sess-live")
			wantLost(t, s)
		})
	}
	t.Run("only an older placement's", func(t *testing.T) {
		s, ctx := policyFixture(t, "")
		execSQL(t, s, ctx, `INSERT INTO placements (id, tenant_id, run_id, host_id, epoch, state) VALUES ('p0', 't1', 'r1', 'h1', 0, 'exited')`)
		execSQL(t, s, ctx, `INSERT INTO snapshots (id, tenant_id, run_id, placement_id, epoch, manifest, uploaded, live, created_at)
			VALUES ('s0', 't1', 'r1', 'p0', 0, '{"volumes": []}', true, true, now() - interval '10 minutes')`)
		exitR1(t, s)
		execSQL(t, s, ctx, `UPDATE snapshots SET available = false WHERE id = 'snapR1'`)
		execSQL(t, s, ctx, `UPDATE runs SET state = 'resuming', updated_at = now() - interval '1 hour' WHERE id = 'r1'`)
		for range 2 {
			if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
				t.Fatal(err)
			}
		}
		wantLost(t, s)
	})
	t.Run("only an exit snapshot of the same placement", func(t *testing.T) {
		s, ctx := policyFixture(t, "")
		execSQL(t, s, ctx, `INSERT INTO snapshots (id, tenant_id, run_id, placement_id, epoch, manifest, uploaded, created_at)
			VALUES ('s1', 't1', 'r1', 'p1', 1, '{"volumes": []}', true, now() - interval '10 minutes')`)
		exitR1(t, s)
		execSQL(t, s, ctx, `UPDATE snapshots SET available = false WHERE id = 'snapR1'`)
		execSQL(t, s, ctx, `UPDATE runs SET state = 'resuming', updated_at = now() - interval '1 hour' WHERE id = 'r1'`)
		for range 2 {
			if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
				t.Fatal(err)
			}
		}
		wantLost(t, s)
	})
	t.Run("only one newer than the lost one", func(t *testing.T) {
		s, ctx := policyFixture(t, "")
		reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-live"))
		uploadLive(t, s, 1, "snapL1")
		exitR1(t, s)
		execSQL(t, s, ctx, `UPDATE snapshots SET created_at = now() + interval '1 minute' WHERE id = 'snapL1'`)
		execSQL(t, s, ctx, `UPDATE snapshots SET available = false WHERE id = 'snapR1'`)
		execSQL(t, s, ctx, `UPDATE runs SET state = 'resuming', updated_at = now() - interval '1 hour' WHERE id = 'r1'`)
		for range 2 {
			if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
				t.Fatal(err)
			}
		}
		wantLost(t, s)
	})
	// The lost snapshot is an earlier placement's: a later one ran from it
	// and took none of its own. Its live snapshots are not the Run's
	// current placement's.
	t.Run("a later placement took none", func(t *testing.T) {
		s, ctx := policyFixture(t, "")
		reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-live"))
		uploadLive(t, s, 1, "snapL1")
		exitR1(t, s)
		execSQL(t, s, ctx, `INSERT INTO placements (id, tenant_id, run_id, host_id, epoch, state) VALUES ('p2', 't1', 'r1', 'h1', 2, 'lost')`)
		execSQL(t, s, ctx, `UPDATE snapshots SET available = false WHERE id = 'snapR1'`)
		execSQL(t, s, ctx, `UPDATE runs SET state = 'resuming', current_epoch = 2, updated_at = now() - interval '1 hour' WHERE id = 'r1'`)
		for range 2 {
			if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
				t.Fatal(err)
			}
		}
		wantLost(t, s)
	})
	t.Run("too old", func(t *testing.T) {
		s, ctx := policyFixture(t, "")
		reportLive(t, s, "h1", 1, liveR1("snapL1", "sess-live"))
		uploadLive(t, s, 1, "snapL1")
		execSQL(t, s, ctx, `UPDATE snapshots SET created_at = now() - interval '2 hours' WHERE id = 'snapL1'`)
		exitR1(t, s)
		execSQL(t, s, ctx, `UPDATE snapshots SET available = false WHERE id = 'snapR1'`)
		execSQL(t, s, ctx, `UPDATE runs SET state = 'resuming', updated_at = now() - interval '1 hour' WHERE id = 'r1'`)
		for range 2 {
			if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
				t.Fatal(err)
			}
		}
		wantLost(t, s)
	})
}

// The fallback's age bound: twice the live snapshot interval, at least an
// hour.
func TestFallbackAge(t *testing.T) {
	for every, want := range map[time.Duration]time.Duration{0: time.Hour, 15 * time.Minute: time.Hour, 45 * time.Minute: 90 * time.Minute} {
		if got := fallbackAge(every); got != want {
			t.Errorf("every %s: %s, want %s", every, got, want)
		}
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
