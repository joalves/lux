package server

import (
	"context"
	"testing"

	"github.com/marcioapm/lux/internal/proto"
)

// preemptedNotUploaded is run_t4caoy7kcnsk4yfn's incident up to its host
// going silent: r1 is preempted on h1, its snapshot snapR1 is reported
// (accepted) but not uploaded, it exits and is queued to resume elsewhere,
// and h1 then misses heartbeats past the lease (a spot instance taken
// back, or merely unreachable). h1 is lost; h2 is up.
func preemptedNotUploaded(t *testing.T) (*Server, context.Context) {
	t.Helper()
	s, ctx := policyFixture(t, "")
	if err := s.hostEvicting(ctx, "h1", proto.Evicting{Reason: "spot interruption (terminate)"}); err != nil {
		t.Fatal(err)
	}
	exitR1(t, s)
	var state, reason string
	systemScan(t, s, `SELECT state, state_reason FROM runs WHERE id = 'r1'`, nil, &state, &reason)
	if state != StateResuming || reason != "auto-resume after preempt" {
		t.Fatalf("after the preempted exit: %s (%s), want resuming", state, reason)
	}
	execSQL(t, s, ctx, `UPDATE hosts SET last_heartbeat = now() - interval '1 hour' WHERE id = 'h1'`)
	execSQL(t, s, ctx, `UPDATE hosts SET last_heartbeat = now() WHERE id = 'h2'`)
	if err := s.reapHosts(ctx); err != nil {
		t.Fatal(err)
	}
	var hostState string
	systemScan(t, s, `SELECT state FROM hosts WHERE id = 'h1'`, nil, &hostState)
	if hostState != "lost" {
		t.Fatalf("h1 %s, want lost", hostState)
	}
	return s, ctx
}

func r1StateAndSnapshot(t *testing.T, s *Server) (state, reason string, available, uploaded bool) {
	t.Helper()
	systemScan(t, s, `SELECT r.state, r.state_reason, sn.available, sn.uploaded
		FROM runs r JOIN snapshots sn ON sn.id = r.snapshot_id WHERE r.id = 'r1'`, nil, &state, &reason, &available, &uploaded)
	return
}

func runEventTypes(t *testing.T, s *Server, typ string) int {
	t.Helper()
	var n int
	systemScan(t, s, `SELECT count(*) FROM run_events WHERE run_id = 'r1' AND type = $1`, []any{typ}, &n)
	return n
}

// The host that holds a Run's only snapshot copy goes silent before its
// upload finishes: the Run is not lost for it. It waits for the upload,
// and once the host is back and the upload lands it resumes elsewhere
// from that snapshot.
func TestSnapshotHostLostBeforeUploadKeepsRunResumable(t *testing.T) {
	s, ctx := preemptedNotUploaded(t)
	for range 2 {
		if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
			t.Fatal(err)
		}
	}
	state, reason, available, _ := r1StateAndSnapshot(t, s)
	if state != StateResuming || !available {
		t.Fatalf("Run %s (%s), snapshot available %v; want resuming, its snapshot still available", state, reason, available)
	}
	if reason != "waiting for snapshot upload" {
		t.Errorf("waiting with reason %q", reason)
	}
	if n := runEventTypes(t, s, "snapshot.unavailable"); n != 0 {
		t.Errorf("%d snapshot.unavailable events", n)
	}

	// h1 comes back and its upload lands.
	execSQL(t, s, ctx, `UPDATE hosts SET state = 'draining', last_heartbeat = now(), lost_at = NULL WHERE id = 'h1'`)
	if err := s.blobUploaded(ctx, &runnerBlob{id: "b-r1-vol", tenantID: "t1", runID: "r1", epoch: 1, kind: "volume"}); err != nil {
		t.Fatal(err)
	}
	if n := runEventTypes(t, s, "snapshot.uploaded"); n != 1 {
		t.Errorf("%d snapshot.uploaded events, want 1", n)
	}
	if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
		t.Fatal(err)
	}
	var host string
	systemScan(t, s, `SELECT host_id FROM placements WHERE run_id = 'r1' AND epoch = 2`, nil, &host)
	if host != "h2" {
		t.Fatalf("placed on %q, want h2", host)
	}
	if a := assignOf(t, s, 2); a.Resume == nil || a.Resume.Snapshot == nil || a.Resume.Snapshot.SnapshotID != "snapR1" {
		t.Fatalf("resume assigned %+v, want snapR1", a.Resume)
	}
}

// A host lost for LostGrace never came back: its copies not uploaded are
// written off, and a Run resuming from one is lost, saying which snapshot,
// on which host, and that it never reached S3.
func TestSnapshotHostLostPastGraceLosesRun(t *testing.T) {
	s, ctx := preemptedNotUploaded(t)
	if err := s.reapLostCopies(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, available, _ := r1StateAndSnapshot(t, s); !available {
		t.Fatal("written off within LostGrace")
	}
	execSQL(t, s, ctx, `UPDATE hosts SET lost_at = now() - $1::interval - interval '1 second' WHERE id = 'h1'`, interval(s.cfg.LostGrace))
	if err := s.reapLostCopies(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
		t.Fatal(err)
	}
	state, reason, available, _ := r1StateAndSnapshot(t, s)
	if state != StateLost || reason != snapshotUnavailableReason || available {
		t.Fatalf("Run %s (%s), snapshot available %v; want lost, unavailable", state, reason, available)
	}
	var data map[string]any
	systemScan(t, s, `SELECT data FROM run_events WHERE run_id = 'r1' AND type = 'snapshot.unavailable'`, nil, &data)
	if data["snapshotId"] != "snapR1" || data["host"] != "h1" || data["uploaded"] != false {
		t.Fatalf("snapshot.unavailable %v", data)
	}

	// The host turns up after all and finishes the upload: the snapshot is
	// available again, for a resume of the lost Run.
	if err := s.blobUploaded(ctx, &runnerBlob{id: "b-r1-vol", tenantID: "t1", runID: "r1", epoch: 1, kind: "volume"}); err != nil {
		t.Fatal(err)
	}
	if _, _, available, uploaded := r1StateAndSnapshot(t, s); !available || !uploaded {
		t.Fatalf("after the late upload: available %v uploaded %v", available, uploaded)
	}
}

// A terminated host takes its copies with it at once, as before: the
// provider says the instance is gone, nothing will upload.
func TestSnapshotHostTerminatedLosesRun(t *testing.T) {
	s, ctx := preemptedNotUploaded(t)
	s.markTerminated(ctx, "h1", "the provider terminated this host")
	if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
		t.Fatal(err)
	}
	if state, _, available, _ := r1StateAndSnapshot(t, s); state != StateLost || available {
		t.Fatalf("Run %s, snapshot available %v; want lost, unavailable", state, available)
	}
}

// An uploaded snapshot's host copy is forgotten when its host is lost:
// the Run is placed from S3 without waiting for the host.
func TestSnapshotHostLostAfterUploadPlacesFromS3(t *testing.T) {
	s, ctx := policyFixture(t, "")
	if err := s.hostEvicting(ctx, "h1", proto.Evicting{Reason: "spot interruption (terminate)"}); err != nil {
		t.Fatal(err)
	}
	exitR1(t, s)
	if err := s.blobUploaded(ctx, &runnerBlob{id: "b-r1-vol", tenantID: "t1", runID: "r1", epoch: 1, kind: "volume"}); err != nil {
		t.Fatal(err)
	}
	execSQL(t, s, ctx, `UPDATE hosts SET last_heartbeat = now() - interval '1 hour' WHERE id = 'h1'`)
	execSQL(t, s, ctx, `UPDATE hosts SET last_heartbeat = now() WHERE id = 'h2'`)
	if err := s.reapHosts(ctx); err != nil {
		t.Fatal(err)
	}
	var hostCopy bool
	systemScan(t, s, `SELECT host_copy FROM snapshots WHERE id = 'snapR1'`, nil, &hostCopy)
	if hostCopy {
		t.Error("a lost host still holds the uploaded copy")
	}
	if _, _, err := s.scheduleBatch(ctx, cursorPos{}); err != nil {
		t.Fatal(err)
	}
	var host string
	systemScan(t, s, `SELECT host_id FROM placements WHERE run_id = 'r1' AND epoch = 2`, nil, &host)
	if host != "h2" {
		t.Fatalf("placed on %q, want h2", host)
	}
}
