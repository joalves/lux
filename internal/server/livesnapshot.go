package server

import (
	"context"
	"errors"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
)

// Live snapshots (docs/concepts.md#live-snapshots). A runner snapshots a
// running placement's state volumes every Assign.LiveSnapshotSec, and after
// an agent's turn ends, then uploads them. Uploaded, the newest becomes the
// Run's snapshot until its placement's exit snapshot is recorded: a Run
// whose host goes before that (a spot reclaim whose exit snapshot cannot
// finish in the two minutes' notice) resumes from it, not from nothing.

// LiveSnapshotHosts: which placements take live snapshots.
const (
	LiveSnapshotsOnSpot = "spot" // placements on spot hosts (the default)
	LiveSnapshotsOnAll  = "all"  // every placement
)

// DefaultLiveSnapshotEvery is how often a running placement is snapshotted
// when luxd's configuration does not say.
const DefaultLiveSnapshotEvery = 15 * time.Minute

// liveSnapshotSec is how often, in seconds, the placement assign makes on
// host h takes live snapshots (Assign.LiveSnapshotSec): 0 when it takes
// none. Only Runs that are resumed from their snapshot take them: never
// keeps nothing, transient keeps state only across a move, and restart
// restores nothing; nor do spot Runs (never, whatever their spec stored).
func (s *Server) liveSnapshotSec(r pendingRun, h *candidateHost) int64 {
	every := s.cfg.LiveSnapshotEvery
	if every <= 0 || r.Spec.Spot {
		return 0
	}
	switch r.Spec.ResumePolicy {
	case "", spec.ResumeAuto, spec.ResumeManual:
	default:
		return 0
	}
	if s.cfg.LiveSnapshotHosts != LiveSnapshotsOnAll && h.Market != MarketSpot {
		return 0
	}
	if !hasStateVolume(r.Spec) {
		return 0
	}
	return max(int64(every.Seconds()), 1)
}

func hasStateVolume(sp spec.RunSpec) bool {
	for _, v := range sp.Volumes {
		if v.Kind == "state" {
			return true
		}
	}
	return false
}

// applySnapshotLive records a running placement's live snapshot: its volume
// blobs, on the host until uploaded, and the snapshot, live, with no copy on
// the host (the runner's volumes went on changing; it deletes the blobs
// once uploaded). A report that does not match the Run's records is
// refused (the runner then deletes its files); one written again is
// accepted as it was. The caller has fenced the report to the current
// placement and holds the Run's row.
func (s *Server) applySnapshotLive(ctx context.Context, tx pgx.Tx, tenantID, hostID, runID string, epoch int, sl proto.SnapshotLive) (refused bool, err error) {
	m := sl.Manifest
	if m.SnapshotID == "" || m.RunID != runID || m.Epoch != epoch || len(m.Volumes) == 0 || m.MoveStop != "" {
		return true, nil
	}
	var placementID string
	if err := tx.QueryRow(ctx, `SELECT id FROM placements WHERE run_id = $1 AND epoch = $2`, runID, epoch).Scan(&placementID); err != nil {
		return false, err
	}
	var gotRun, gotPlacement string
	var gotEpoch int
	var gotLive bool
	var stored proto.Manifest
	err = tx.QueryRow(ctx, `SELECT run_id, placement_id, epoch, live, manifest FROM snapshots WHERE id = $1`, m.SnapshotID).
		Scan(&gotRun, &gotPlacement, &gotEpoch, &gotLive, &stored)
	switch {
	case err == nil:
		return !(gotRun == runID && gotPlacement == placementID && gotEpoch == epoch && gotLive && reflect.DeepEqual(stored, m)), nil
	case !errors.Is(err, pgx.ErrNoRows):
		return false, err
	}
	sp, err := tx.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer sp.Rollback(ctx)
	var total int64
	for _, v := range m.Volumes {
		total += v.Size
		err := insertBlob(ctx, sp, tenantID, runID, epoch, hostID, v.BlobID, "volume", v.Name, v.Size, v.SHA256, "")
		var foreign *foreignBlobError
		if errors.As(err, &foreign) {
			s.log.Warn("live snapshot report refused", "host", hostID, "run", runID, "epoch", epoch, "err", err)
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
	if _, err := sp.Exec(ctx, `INSERT INTO snapshots (id, tenant_id, run_id, placement_id, epoch, manifest, host_id, owns_records, live, host_copy)
		VALUES ($1, $2, $3, $4, $5, $6, $7, true, true, false)`, m.SnapshotID, tenantID, runID, placementID, epoch, m, hostID); err != nil {
		return false, err
	}
	if m.SessionID != "" {
		if err := recordSession(ctx, sp, tenantID, runID, epoch, m.SessionID); err != nil {
			return false, err
		}
	}
	// A hint for reapSuperseded: one never made the Run's (an exit
	// snapshot came first) is deleted once the Run's own is uploaded.
	if _, err := sp.Exec(ctx, `UPDATE runs SET snapshots_superseded = true WHERE id = $1`, runID); err != nil {
		return false, err
	}
	if err := addEvent(ctx, sp, tenantID, runID, epoch, "snapshot.live", map[string]any{"snapshotId": m.SnapshotID, "bytes": total, "volumes": len(m.Volumes)}); err != nil {
		return false, err
	}
	return false, sp.Commit(ctx)
}

// promoteLiveSnapshot makes the newest uploaded live snapshot of a Run's
// placement epoch the Run's snapshot, with its session, while epoch is the
// Run's current placement and no exit snapshot of it is recorded (nor
// refused: a person decides what that Run restores): a newer restore point
// than any it has. What it replaced is superseded (reapSuperseded deletes
// it). The caller holds the Run's row.
func promoteLiveSnapshot(ctx context.Context, tx pgx.Tx, runID string, epoch int) (string, error) {
	var promoted string
	err := tx.QueryRow(ctx, `WITH best AS (
			SELECT s.id, s.manifest, s.created_at FROM snapshots s
			WHERE s.run_id = $1 AND s.epoch = $2 AND s.live AND s.uploaded AND s.available
			ORDER BY s.created_at DESC, s.id DESC LIMIT 1
		)
		UPDATE runs r SET snapshot_id = best.id,
			session_id = CASE WHEN coalesce(best.manifest->>'sessionId', '') <> '' THEN best.manifest->>'sessionId' ELSE r.session_id END,
			snapshots_superseded = r.snapshots_superseded OR r.snapshot_id IS NOT NULL
		FROM best
		WHERE r.id = $1 AND r.current_epoch = $2 AND r.state <> 'terminated' AND r.snapshot_id IS DISTINCT FROM best.id
		  AND NOT EXISTS (SELECT 1 FROM snapshots x WHERE x.run_id = $1 AND x.epoch = $2 AND NOT x.live)
		  AND NOT EXISTS (SELECT 1 FROM placements p WHERE p.run_id = $1 AND p.epoch = $2 AND p.snapshot_refused)
		  AND NOT EXISTS (SELECT 1 FROM snapshots c WHERE c.id = r.snapshot_id AND c.epoch = $2 AND c.created_at > best.created_at)
		RETURNING best.id`, runID, epoch).Scan(&promoted)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return promoted, err
}

// fallBackToUploaded points a Run whose snapshot will not be restored (it
// was lost with its host before its upload finished) at the newest
// snapshot, no newer than that one, that is uploaded and available (a live
// one, most likely), with that snapshot's session (else the Run's: one the
// adapter cannot resume starts afresh, lux.session.lost), and says so in a
// snapshot.fallback event. "" when there is none (the Run keeps its
// snapshot). The caller holds the Run's row.
func fallBackToUploaded(ctx context.Context, tx pgx.Tx, tenantID, runID string, epoch int, why string) (string, error) {
	var from *string
	var to string
	err := tx.QueryRow(ctx, `WITH best AS (
			SELECT s.id, s.manifest FROM snapshots s JOIN runs r ON r.id = s.run_id
			LEFT JOIN snapshots cur ON cur.id = r.snapshot_id
			WHERE s.run_id = $1 AND s.uploaded AND s.available AND s.id IS DISTINCT FROM r.snapshot_id
			  AND (cur.id IS NULL OR s.created_at <= cur.created_at)
			ORDER BY s.epoch DESC, s.created_at DESC, s.id DESC LIMIT 1
		), old AS (SELECT snapshot_id FROM runs WHERE id = $1)
		UPDATE runs r SET snapshot_id = best.id,
			session_id = CASE WHEN coalesce(best.manifest->>'sessionId', '') <> '' THEN best.manifest->>'sessionId' ELSE r.session_id END,
			snapshots_superseded = true
		FROM best, old
		WHERE r.id = $1
		RETURNING old.snapshot_id, best.id`, runID).Scan(&from, &to)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	d := map[string]any{"snapshotId": to, "reason": why}
	if from != nil {
		d["from"] = *from
	}
	return to, addEvent(ctx, tx, tenantID, runID, epoch, "snapshot.fallback", d)
}
