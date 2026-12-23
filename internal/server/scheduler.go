package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/marcioapm/lux/internal/ids"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
	"github.com/marcioapm/lux/internal/store"
)

func (s *Server) schedulerLoop(ctx context.Context) {
	t := time.NewTicker(s.cfg.Tick)
	defer t.Stop()
	for {
		if err := s.scheduleOnce(ctx); err != nil && ctx.Err() == nil {
			s.log.Warn("schedule", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-s.kick:
		}
	}
}

type candidateHost struct {
	ID        string
	TenantID  *string
	Pool      string
	Labels    map[string]string
	Capacity  proto.Capacity
	Images    []string
	Mirrors   []string
	UsedCPUs  float64
	UsedMem   int64
	UsedDisk  int64
	UsedRuns  int
	Tenants   []string // tenants with live placements here
	Shared    bool
	PoolID    string
	Retired   bool // its pool is retired
	Connected bool
	// Caps: the optional features its runner said it has (hosts.capabilities).
	Caps []string
	// CapEpoch: hosts.capacity_epoch, bumped by every runner hello.
	CapEpoch int64
	// Shape: its pool's shape as stored (JSON text, "" for none).
	Shape string
	// DiskPressure: its runner's latest heartbeat reported disk pressure
	// (hosts.disk_pressure); nil otherwise.
	DiskPressure *proto.DiskPressure
	// Market: hosts.market (MarketSpot, MarketOnDemand), "" for a static
	// host or one whose launch did not say.
	Market string
	// Spots: its live spot placements, oldest first (spot.go).
	Spots []spotPlacement
	// Pledges: per normal Run, the extra reservation its spot pledge here
	// holds beyond its victims' live usage (spot.go).
	Pledges map[string]freeVec
	age     *capacityAge
	// noSpots: this host with every spot placement released, as
	// withoutSpots last simulated it; nil once any usage changes.
	noSpots *candidateHost
}

type pendingRun struct {
	ID            string
	TenantID      string
	State         string
	Spec          spec.RunSpec
	SnapshotID    *string
	SessionID     string
	Epoch         int
	PendingInput  json.RawMessage
	PendingSync   []proto.SyncRef
	ImageResolved *proto.ImageResolution
	HasSecrets    bool
	// PoolID: runs.pool_id, the pool it is bound to; nil until a pool of
	// its spec's name exists (bindPool).
	PoolID *string
	// Shape: its pool's, nil for an unshaped pool (hostFit's shape gate).
	Shape *PoolShape
	// Pack: its pool places by pack, not spread (packs).
	Pack bool
	// Registry: it has a registry grant.
	Registry bool
	// An operator's say: the host it must go to, or one it must not.
	PlaceOn   string
	AvoidHost string
}

// scheduleOnce considers every Run waiting for a host, a batch at a time,
// with SKIP LOCKED so several luxd instances can schedule at once. The
// batches walk the queue by (updated_at, id), so Runs that cannot be
// placed do not hide the ones behind them.
func (s *Server) scheduleOnce(ctx context.Context) error {
	if err := s.cleanupPledges(ctx); err != nil {
		return err
	}
	var after cursorPos
	defer func() {
		if err := s.signalReclaims(ctx); err != nil && ctx.Err() == nil {
			s.log.Warn("spot reclaim", "err", err)
		}
	}()
	for range 50 {
		next, more, err := s.scheduleBatch(ctx, after)
		if err != nil || !more {
			return err
		}
		after = next
	}
	return nil
}

type cursorPos struct {
	updated time.Time
	id      string
}

// secretsGrace is how long a Run with secrets waits for this luxd to hold
// its values before they are declared lost. Submit and resume cache them
// before committing, so a Run this instance accepted always has them; the
// grace is for Runs accepted by another instance (which schedules them
// itself) and for this instance having restarted. It is the host lease:
// how long luxd waits on anything that may still be in flight elsewhere.
func (s *Server) secretsGrace() time.Duration { return s.cfg.LeaseDuration }

// scheduleBatch looks at up to 20 waiting Runs after pos, placing what it
// can and recording why the rest wait. Everything it writes is committed.
func (s *Server) scheduleBatch(ctx context.Context, pos cursorPos) (cursorPos, bool, error) {
	var notify []string
	var last cursorPos
	var n int
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT id, tenant_id, state, spec, snapshot_id, session_id, current_epoch, pending_input, pending_sync, image_resolved,
				jsonb_array_length(secrets) > 0, coalesce(place_on, ''), coalesce(avoid_host, ''), pool_id, updated_at, updated_at < now() - $3::interval, registry_access IS NOT NULL
			FROM runs WHERE state IN `+queuedRunStates+` AND NOT terminate_requested
			  AND (updated_at, id) > ($1, $2)
			ORDER BY updated_at, id FOR UPDATE SKIP LOCKED LIMIT 20`,
			pos.updated, pos.id, interval(s.secretsGrace()))
		if err != nil {
			return err
		}
		type item struct {
			r        pendingRun
			updated  time.Time
			graceful bool
		}
		var items []item
		for rows.Next() {
			var it item
			r := &it.r
			if err := rows.Scan(&r.ID, &r.TenantID, &r.State, &r.Spec, &r.SnapshotID, &r.SessionID, &r.Epoch, &r.PendingInput, &r.PendingSync,
				&r.ImageResolved, &r.HasSecrets, &r.PlaceOn, &r.AvoidHost, &r.PoolID, &it.updated, &it.graceful, &r.Registry); err != nil {
				rows.Close()
				return err
			}
			items = append(items, it)
		}
		rows.Close()
		n = len(items)
		if n == 0 {
			return nil
		}
		last = cursorPos{items[n-1].updated, items[n-1].r.ID}
		pools, tenants, chosen := make([]*string, 0, n), make([]string, 0, n), make([]string, 0, n)
		for i := range items {
			r := &items[i].r
			if r.PoolID == nil {
				if err := bindPool(ctx, tx, r); err != nil {
					return err
				}
			}
			pools = append(pools, r.PoolID)
			tenants = append(tenants, r.TenantID)
			chosen = append(chosen, r.PlaceOn)
		}
		policies, err := poolPolicies(ctx, tx, pools)
		if err != nil {
			return err
		}
		for i := range items {
			if r := &items[i].r; r.PoolID != nil {
				pp := policies[*r.PoolID]
				r.Shape, r.Pack = pp.shape, packs(pp.placement, pp.shape != nil)
			}
		}
		// Discovery is not a reservation; candidateHosts rechecks the same
		// IDs after the advisory locks are acquired.
		hostIDs, err := s.eligibleHostIDs(ctx, tx, pools, tenants, chosen)
		if err != nil {
			return err
		}
		for _, hostID := range hostIDs {
			if err := lockCostHost(ctx, tx, hostID); err != nil {
				return err
			}
		}
		if err := s.dropPledges(ctx, tx, hostIDs); err != nil {
			return err
		}
		hosts, err := s.candidateHosts(ctx, tx, hostIDs)
		if err != nil {
			return err
		}
		// Queued normal demand, read once for the batch's first spot Run.
		var demand []pendingRun
		demandRead, demandOK := false, false
		now := s.now()
		for _, it := range items {
			r := it.r
			// Secret values live only in memory. If this luxd does not hold
			// them past the grace period (it restarted, or they went to an
			// instance that is gone), the Run cannot start until someone
			// supplies them again: it stops, resumable with its secrets. A
			// never or transient Run cannot be resumed by request (even one
			// queued after a move), so it ends terminated.
			if _, ok := s.secrets.get(r.ID); r.HasSecrets && !ok {
				if it.graceful {
					why := secretsLostReason
					if spec.RefusesResume(r.Spec.ResumePolicy) {
						why = secretsLostNeverReason
					}
					if _, err := s.endRun(ctx, tx, runEnd{tenantID: r.TenantID, runID: r.ID, epoch: r.Epoch,
						policy: r.Spec.ResumePolicy, state: StateStopped, reason: why}); err != nil {
						return err
					}
				}
				continue
			}
			// The snapshot is checked before a host is looked for, so a Run
			// that cannot restore it fails instead of waiting (for its
			// upload, say); assign checks it again.
			if r.SnapshotID != nil {
				_, err := restoreManifest(ctx, tx, r.ID, *r.SnapshotID)
				failed, err := s.failUnrestorable(ctx, tx, r, err)
				if err != nil {
					return err
				}
				if failed {
					continue
				}
			}
			var h *candidateHost
			var wait string
			if r.Spec.Spot {
				if !demandRead {
					if demand, demandOK, err = normalDemand(ctx, tx, hosts); err != nil {
						return err
					}
					demandRead = true
				}
				if demandOK {
					adm := spotAdmission(r, hosts, demand, now)
					h, wait = adm.Host, spotWaitReason(adm.Blockers)
				} else {
					wait = spotWaitReason([]AdmissionBlocker{{Code: blockNormalPending}})
				}
			} else {
				h, wait, err = s.pickHost(ctx, tx, r, hosts)
				if err != nil {
					return err
				}
				if h == nil && reclaimable(wait) && !hasPledge(hosts, r.ID) {
					if vh, victims := reclaimPlan(r, hosts); vh != nil {
						ok, err := pledge(ctx, tx, r, vh, victims)
						if err != nil {
							return err
						}
						if ok {
							wait = reclaimWaitReason
						}
					}
				}
			}
			if h == nil {
				if err := s.noHost(ctx, tx, r, wait); err != nil {
					return err
				}
				continue
			}
			failed, err := s.failUnrestorable(ctx, tx, r, s.assign(ctx, tx, r, h))
			if err != nil {
				return err
			}
			if failed {
				continue
			}
			h.age.observe(ageKey(h), now, freeOf(h))
			notify = append(notify, h.ID)
		}
		for _, h := range hosts {
			h.age.observe(ageKey(h), now, freeOf(h))
		}
		return saveCapacityAge(ctx, tx, hosts)
	})
	if err != nil {
		return pos, false, err
	}
	for _, h := range notify {
		s.hub.Notify(h)
	}
	return last, n == 20, nil
}

// bindPool binds a Run submitted to a name no pool had to the pool that
// has it now (the tenant's, else the platform's), if any.
func bindPool(ctx context.Context, tx pgx.Tx, r *pendingRun) error {
	err := tx.QueryRow(ctx, `UPDATE runs SET pool_id = (SELECT p.id FROM pools p
			WHERE p.name = $2 AND NOT p.retired AND (p.tenant_id = $3 OR p.tenant_id IS NULL)
			ORDER BY p.tenant_id NULLS LAST LIMIT 1)
		WHERE id = $1 RETURNING pool_id`, r.ID, r.Spec.Placement.Pool, r.TenantID).Scan(&r.PoolID)
	return err
}

// poolPolicy is what the scheduler reads of a Run's pool: its shape (nil:
// unshaped) and its stored placement ("": the default).
type poolPolicy struct {
	shape     *PoolShape
	placement string
}

// poolPolicies is the policy of each pool among ids, by id; one query.
func poolPolicies(ctx context.Context, tx pgx.Tx, ids []*string) (map[string]poolPolicy, error) {
	rows, err := tx.Query(ctx, `SELECT id, shape, coalesce(placement, '') FROM pools WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]poolPolicy{}
	for rows.Next() {
		var id string
		var pp poolPolicy
		if err := rows.Scan(&id, &pp.shape, &pp.placement); err != nil {
			return nil, err
		}
		out[id] = pp
	}
	return out, rows.Err()
}

// eligibleHostIDs finds hosts in the requested pools (by id, not retired:
// pickHost's rule), or explicitly chosen hosts, whose tenancy permits at
// least one Run in the batch. The result is ordered so all schedulers
// acquire advisory locks in the same order.
func (s *Server) eligibleHostIDs(ctx context.Context, tx pgx.Tx, pools []*string, tenants, chosen []string) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT h.id FROM hosts h
		WHERE h.state = 'ready' AND NOT h.draining AND h.last_heartbeat > now() - $1::interval
		  AND EXISTS (SELECT 1 FROM unnest($2::text[], $3::text[], $4::text[]) AS run(pool, tenant, chosen)
			WHERE (h.tenant_id IS NULL OR h.tenant_id = run.tenant)
			  AND (h.pool_id = run.pool AND NOT EXISTS (SELECT 1 FROM pools p WHERE p.id = h.pool_id AND p.retired)
			       OR h.id = run.chosen))
		ORDER BY h.id`, interval(s.cfg.LeaseDuration), pools, tenants, chosen)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s *Server) candidateHosts(ctx context.Context, tx pgx.Tx, lockedIDs []string) ([]*candidateHost, error) {
	if len(lockedIDs) == 0 {
		return nil, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT h.id, h.tenant_id, coalesce(p.name, ''), coalesce(h.pool_id, ''), h.labels, h.capacity, coalesce(h.caches->'images', '[]'),
			coalesce(h.caches->'gitMirrors', '[]'),
			coalesce(p.shared AND p.tenant_id IS NULL, false), coalesce(p.retired, false), h.capabilities, h.capacity_epoch, coalesce(p.shape::text, ''),
			h.disk_pressure, coalesce(h.market, '')
		FROM hosts h LEFT JOIN pools p ON p.id = h.pool_id
		WHERE h.id = ANY($2) AND h.state = 'ready' AND NOT h.draining
		  AND h.last_heartbeat > now() - $1::interval`,
		interval(s.cfg.LeaseDuration), lockedIDs)
	if err != nil {
		return nil, err
	}
	var hosts []*candidateHost
	byID := map[string]*candidateHost{}
	for rows.Next() {
		h := &candidateHost{}
		var images []string
		if err := rows.Scan(&h.ID, &h.TenantID, &h.Pool, &h.PoolID, &h.Labels, &h.Capacity, &images, &h.Mirrors, &h.Shared, &h.Retired, &h.Caps, &h.CapEpoch, &h.Shape,
			&h.DiskPressure, &h.Market); err != nil {
			rows.Close()
			return nil, err
		}
		h.Images = images
		h.Connected = s.hub.Reachable(h.ID)
		hosts = append(hosts, h)
		byID[h.ID] = h
	}
	rows.Close()
	used, err := tx.Query(ctx, `SELECT p.host_id, p.tenant_id, p.resources, p.id, p.run_id, coalesce(r.spec->>'spot', '') = 'true', coalesce(p.reclaim_for, '')
		FROM placements p JOIN runs r ON r.id = p.run_id
		WHERE p.host_id = ANY($1) AND p.state IN `+livePlacementStates+`
		ORDER BY p.created_at, p.id`, lockedIDs)
	if err != nil {
		return nil, err
	}
	for used.Next() {
		var hostID, tenantID string
		var sp spotPlacement
		var spot bool
		if err := used.Scan(&hostID, &tenantID, &sp.Res, &sp.ID, &sp.RunID, &spot, &sp.ReclaimFor); err != nil {
			used.Close()
			return nil, err
		}
		if h := byID[hostID]; h != nil {
			h.reserve(usageOf(sp.Res))
			h.Tenants = append(h.Tenants, tenantID)
			if spot {
				sp.TenantID = tenantID
				h.Spots = append(h.Spots, sp)
			}
		}
	}
	used.Close()
	if err := used.Err(); err != nil {
		return nil, err
	}
	if err := loadPledges(ctx, tx, lockedIDs, byID); err != nil {
		return nil, err
	}
	return hosts, s.loadCapacityAge(ctx, tx, lockedIDs, byID)
}

// pickHost chooses where a Run goes. Hard constraints first (tenancy, pool,
// labels, capacity), then affinity: the host holding the Run's snapshot
// wins outright (a resume there moves nothing), then hosts with the image
// cached, then soft label preferences. A pack pool (r.Pack) puts the most
// allocated host first instead, affinity breaking ties (packOrder); a
// snapshot only one host may restore, or a host to avoid, still decides.
//
// wait is a human-readable reason when no host is chosen.
func (s *Server) pickHost(ctx context.Context, tx pgx.Tx, r pendingRun, hosts []*candidateHost) (*candidateHost, string, error) {
	// Where is the snapshot we must resume from, and may another host use it?
	var snapHost string
	var snapUploaded, snapAvailable, snapHostCopy bool
	if r.SnapshotID != nil {
		err := tx.QueryRow(ctx, `SELECT coalesce(host_id, ''), uploaded, available, host_copy FROM snapshots WHERE id = $1`,
			*r.SnapshotID).Scan(&snapHost, &snapUploaded, &snapAvailable, &snapHostCopy)
		if err != nil {
			return nil, "", err
		}
		if !snapAvailable {
			return nil, "snapshot unavailable", nil
		}
		if !snapHostCopy {
			snapHost = ""
		}
	}

	type scored struct {
		h     *candidateHost
		score int
	}
	var ok []scored
	var packed []packCandidate
	reason := "no host matches"
	if r.PlaceOn != "" {
		// A chosen host that can no longer take Runs (drained, lost, gone:
		// not a candidate) must not hold the Run forever: the choice
		// lapses, and the Run goes wherever it may.
		if slices.ContainsFunc(hosts, func(h *candidateHost) bool { return h.ID == r.PlaceOn }) {
			reason = "waiting for its chosen host"
		} else {
			if _, err := tx.Exec(ctx, `UPDATE runs SET place_on = NULL WHERE id = $1`, r.ID); err != nil {
				return nil, "", err
			}
			r.PlaceOn = ""
		}
	}
	var waiting waitCapacity
	claimedLive := false
	for _, h := range hosts {
		// A host still holding a live victim claimed for this Run is not
		// used until every such victim has released, even if other
		// releases make the Run fit there now.
		if slices.ContainsFunc(h.Spots, func(sp spotPlacement) bool { return sp.ReclaimFor == r.ID }) {
			claimedLive = true
			continue
		}
		// forRun: the Run's own pledge is not counted against it.
		if blockers := hostFit(r, h.forRun(r.ID)); len(blockers) != 0 {
			waiting.add(blockers)
			continue
		}
		// A snapshot only on another host, not yet uploaded: that host must
		// finish the upload first (it just reported it; it is alive).
		if snapHost != "" && h.ID != snapHost && !snapUploaded {
			reason = "waiting for snapshot upload"
			continue
		}
		// Moving away (a migration): its snapshot's host is the one it
		// left, so wait for the upload rather than go straight back.
		if h.ID == r.AvoidHost && snapHost == h.ID && !snapUploaded {
			reason = "waiting for snapshot upload"
			continue
		}
		sc := 0
		if snapHost == h.ID {
			sc += 1000
		}
		if r.Spec.Image.Ref != "" {
			for _, img := range h.Images {
				if img == r.Spec.Image.Ref {
					sc += 100
				}
			}
		}
		// Mirrors cached: a clone there is a local copy plus a fetch.
		if r.Spec.Git != nil {
			for _, repo := range r.Spec.Git.Repositories {
				if slices.Contains(h.Mirrors, repo.URL) {
					sc += 50
				}
			}
		}
		for k, v := range r.Spec.Placement.Prefers {
			if h.Labels[k] == v {
				sc += 10
			}
		}
		if r.Pack {
			packed = append(packed, packCandidateOf(h, r.AvoidHost, sc))
			continue
		}
		// Spread: fewer running Runs first.
		sc -= h.UsedRuns
		if h.ID == r.AvoidHost {
			sc -= 100000
		}
		ok = append(ok, scored{h, sc})
	}
	if len(packed) > 0 {
		return slices.MinFunc(packed, packOrder).h, "", nil
	}
	if len(ok) == 0 {
		if w := waiting.reason(r); reason != "waiting for snapshot upload" && w != "" {
			reason = w
		}
		if claimedLive && reason != "waiting for snapshot upload" {
			reason = reclaimWaitReason
		}
		return nil, reason, nil
	}
	sort.SliceStable(ok, func(i, j int) bool { return ok[i].score > ok[j].score })
	return ok[0].h, "", nil
}

// noHost records why a Run is waiting, and asks a provider for a host if
// its pool has one.
func (s *Server) noHost(ctx context.Context, tx pgx.Tx, r pendingRun, wait string) error {
	if wait == "snapshot unavailable" {
		// Its host went before the upload finished (a spot reclaim whose
		// exit snapshot could not upload in the notice, say): the same
		// placement's newest uploaded live snapshot is the next best
		// restore point. The Run is placed from it on a later pass.
		// Only for auto: manual and transient Runs end lost as before, for
		// a person to decide what they restore.
		if p := r.Spec.ResumePolicy; p == "" || p == spec.ResumeAuto {
			to, err := fallBackToUploaded(ctx, tx, r.TenantID, r.ID, r.Epoch, fallbackAge(s.cfg.LiveSnapshotEvery), snapshotLostReason)
			if err != nil || to != "" {
				return err
			}
		}
		_, err := s.endRun(ctx, tx, runEnd{tenantID: r.TenantID, runID: r.ID, epoch: r.Epoch,
			policy: r.Spec.ResumePolicy, state: StateLost, reason: snapshotUnavailableReason})
		return err
	}
	// Its pool's provider. A removed pool (retired) has no stand-in;
	// re-creating it (the same row) serves the Run again.
	var provider, name string
	var retired bool
	if r.PoolID != nil {
		err := tx.QueryRow(ctx, `SELECT provider, name, retired FROM pools WHERE id = $1`, *r.PoolID).Scan(&provider, &name, &retired)
		if err != nil {
			return err
		}
	}
	if retired {
		provider = ""
		if wait == "no host matches" {
			wait = fmt.Sprintf("its pool %s was removed", name)
		}
	}
	var err error
	if !r.Spec.Spot && provider != "" && provider != "static" && wait != "waiting for snapshot upload" {
		if r.State != StateProvisioning {
			return setRunState(ctx, tx, r.TenantID, r.ID, StateProvisioning, wait, r.Epoch)
		}
	}
	_, err = tx.Exec(ctx, `UPDATE runs SET state_reason = $2 WHERE id = $1 AND state_reason <> $2`, r.ID, wait)
	return err
}

// assign creates the next placement: a new epoch, fenced. Everything the
// previous placement reports from now on is stale.
func (s *Server) assign(ctx context.Context, tx pgx.Tx, r pendingRun, h *candidateHost) error {
	var snap *proto.Manifest
	if r.SnapshotID != nil {
		m, err := restoreManifest(ctx, tx, r.ID, *r.SnapshotID)
		if err != nil {
			return err
		}
		snap = m
		// A live snapshot holds the session it names, as of its export:
		// one the agent reported after it is not in the restored state.
		// Unless that session was found lost since (session.lost): its
		// transcript is not in the snapshot either, and resuming it again
		// would only repeat the recovery.
		var live, lost bool
		if err := tx.QueryRow(ctx, `SELECT s.live, EXISTS (SELECT 1 FROM run_events e
				WHERE e.run_id = s.run_id AND e.type = $2 AND e.data->>'sessionId' = s.manifest->>'sessionId' AND e.created_at > s.created_at)
			FROM snapshots s WHERE s.id = $1`, *r.SnapshotID, proto.RunEvSessionLost).Scan(&live, &lost); err != nil {
			return err
		}
		if live && !lost && m.SessionID != "" && m.SessionID != r.SessionID {
			r.SessionID = m.SessionID
			if _, err := tx.Exec(ctx, `UPDATE runs SET session_id = $2 WHERE id = $1`, r.ID, r.SessionID); err != nil {
				return err
			}
		}
	}
	epoch := r.Epoch + 1
	placementID := ids.New(ids.Placement)
	// needed_since: when the Run started needing this placement (placement
	// time, GET /v1/runs); the Run no longer waits once it is assigned.
	_, err := tx.Exec(ctx, `INSERT INTO placements (id, tenant_id, run_id, host_id, epoch, state, resources, lease_expires_at, needed_since)
		VALUES ($1, $2, $3, $4, $5, 'assigned', $6, now() + $7::interval, (SELECT needs_host_since FROM runs WHERE id = $3))`,
		placementID, r.TenantID, r.ID, h.ID, epoch, r.Spec.Resources,
		// Generous first lease: pulling or building the image can be slow,
		// and heartbeats renew it once the runner has the placement.
		interval(s.cfg.LeaseDuration*4))
	if err != nil {
		return err
	}
	// A snapshot restores files; only an existing agent session suppresses
	// the initial prompt and releases its stored images.
	resume := r.SnapshotID != nil || r.SessionID != ""
	agentResume := r.SessionID != ""
	if _, err := tx.Exec(ctx, `UPDATE runs SET current_epoch = $2, state = 'scheduled', state_reason = '', pending_input = NULL, pending_sync = NULL,
			place_on = NULL, avoid_host = NULL, needs_host_since = NULL,
			prompt_attachments = CASE WHEN $3 THEN NULL ELSE prompt_attachments END,
			first_scheduled_at = coalesce(first_scheduled_at, now()), updated_at = now(), state_changed_at = now()
		WHERE id = $1`, r.ID, epoch, agentResume); err != nil {
		return err
	}
	// The placement is on the Run, its host and its host's pool alike.
	// snapshotId: what its volumes start from (null: empty), the lineage
	// its repositories' bases follow (lineageBases).
	if err := addEvent(ctx, tx, r.TenantID, r.ID, epoch, "state", map[string]any{"state": StateScheduled, "host": h.ID, "pool": h.Pool, "poolId": h.PoolID, "snapshotId": r.SnapshotID}); err != nil {
		return err
	}
	if err := noteStage(ctx, tx, r.ID); err != nil {
		return err
	}
	placed := map[string]any{"run": r.ID, "epoch": epoch, "host": h.ID, "resources": r.Spec.Resources}
	if err := hostEvent(ctx, tx, h.ID, evPlacementAssign, placed); err != nil {
		return err
	}
	if err := hostPoolEvent(ctx, tx, h.ID, evPlacement, placed); err != nil {
		return err
	}

	a := proto.Assign{RunID: r.ID, TenantID: r.TenantID, Epoch: epoch, Spec: r.Spec, ImageResolved: r.ImageResolved, Sync: r.PendingSync}
	a.CheckpointBytes = s.cfg.CheckpointBytes
	if a.CheckpointBytes <= 0 {
		a.CheckpointBytes = proto.DefaultCheckpointBytes
	}
	a.LiveSnapshotSec = s.liveSnapshotSec(r, h)
	if r.Registry {
		a.Registry = &proto.AssignRegistry{Host: s.cfg.Registry.IntegrationHost, Region: s.cfg.Registry.Region}
	}
	a.CheckpointRefs = map[string]string{}
	rows, err := tx.Query(ctx, `SELECT repo,refs FROM git_checkpoints WHERE run_id=$1 AND latest AND uploaded`, r.ID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var repo string
		var refs map[string]string
		if err := rows.Scan(&repo, &refs); err != nil {
			rows.Close()
			return err
		}
		var names []string
		for ref := range refs {
			if ref != "HEAD" {
				names = append(names, ref)
			}
		}
		slices.Sort(names)
		var lines []string
		for _, ref := range names {
			lines = append(lines, refs[ref]+" "+ref)
		}
		lines = append(lines, refs["HEAD"]+" HEAD")
		a.CheckpointRefs[repo] = strings.Join(lines, "\n")
	}
	rows.Close()
	if rows.Err() != nil {
		return rows.Err()
	}
	if r.SnapshotID != nil {
		if a.GitBases, a.SyncBases, err = lineageBases(ctx, tx, r.ID, epoch); err != nil {
			return err
		}
	}
	if resume {
		a.Resume = &proto.ResumeInfo{SessionID: r.SessionID, Snapshot: snap}
	}
	if !agentResume {
		// Read here only: no other path that loads a queued Run needs them.
		if err := tx.QueryRow(ctx, `SELECT prompt_attachments FROM runs WHERE id = $1`, r.ID).Scan(&a.PromptAttachments); err != nil {
			return err
		}
	}
	if len(r.PendingInput) > 0 {
		var in proto.Input
		if err := json.Unmarshal(r.PendingInput, &in); err == nil {
			a.Input = &in
		}
	}
	// Secrets are attached when the message is sent, from memory.
	if err := enqueue(ctx, tx, h.ID, r.ID, epoch, proto.MsgAssign, a); err != nil {
		return err
	}
	// Then its servers: every attached one that is up starts on every
	// placement, running afterSync first as its sync's modes say.
	if err := s.startAttachedServers(ctx, tx, r.TenantID, r.ID, epoch, afterSyncFor(a.Sync)); err != nil {
		return err
	}
	reserveHost(h, r)
	return s.releasePledge(ctx, tx, r.ID, h)
}

// foreignSnapshotReason: why a Run whose snapshot cannot be restored failed.
const foreignSnapshotReason = "its snapshot does not match this Run's blob records"

// snapshotUnavailableReason: why a Run whose snapshot no host or blob store
// holds any more is lost.
const snapshotUnavailableReason = "its snapshot is no longer available"

// snapshotLostReason: why a queued Run fell back to an older snapshot
// (snapshot.fallback).
const snapshotLostReason = "its snapshot was lost with its host before its upload finished"

// secretsLostReason (secretsLostNeverReason for a never or transient Run,
// which cannot be resumed by request) is the state_reason of a queued Run
// whose secret values no luxd holds any more.
const (
	secretsLostReason      = "secrets must be supplied again: resume with them"
	secretsLostNeverReason = "its secrets are no longer held"
)

// failUnrestorable fails a queued Run whose snapshot restoreManifest
// refused (err a *foreignBlobError), and reports whether it did: a never
// Run ends terminated instead. Nothing was written for a placement;
// resuming the Run again meets the same check.
func (s *Server) failUnrestorable(ctx context.Context, tx pgx.Tx, r pendingRun, err error) (bool, error) {
	var foreign *foreignBlobError
	if !errors.As(err, &foreign) {
		return false, err
	}
	s.log.Warn("resume refused", "run", r.ID, "snapshot", *r.SnapshotID, "err", err)
	if _, err := s.endRun(ctx, tx, runEnd{tenantID: r.TenantID, runID: r.ID, epoch: r.Epoch,
		policy: r.Spec.ResumePolicy, state: StateFailed, reason: foreignSnapshotReason}); err != nil {
		return false, err
	}
	return true, nil
}

// restoreManifest is the snapshot a placement restores: its stored manifest,
// with every volume checked to be a volume blob the Run recorded in the
// snapshot's own placement (epoch), and its size and sha256 taken from that
// blob's row. A volume that is not is a *foreignBlobError.
func restoreManifest(ctx context.Context, tx pgx.Tx, runID, snapshotID string) (*proto.Manifest, error) {
	var m proto.Manifest
	var epoch int
	err := tx.QueryRow(ctx, `SELECT manifest, epoch FROM snapshots WHERE id = $1 AND run_id = $2`, snapshotID, runID).Scan(&m, &epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, &foreignBlobError{snapshotID}
	}
	if err != nil {
		return nil, err
	}
	type blobRow struct {
		Size   int64
		SHA256 string
	}
	want := make([]string, len(m.Volumes))
	for i, v := range m.Volumes {
		want[i] = v.BlobID
	}
	rows, err := tx.Query(ctx, `SELECT id, size, sha256 FROM blobs
		WHERE id = ANY($1) AND run_id = $2 AND epoch = $3 AND kind = 'volume'`, want, runID, epoch)
	if err != nil {
		return nil, err
	}
	own := map[string]blobRow{}
	for rows.Next() {
		var id string
		var b blobRow
		if err := rows.Scan(&id, &b.Size, &b.SHA256); err != nil {
			rows.Close()
			return nil, err
		}
		own[id] = b
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range m.Volumes {
		b, ok := own[m.Volumes[i].BlobID]
		if !ok {
			return nil, &foreignBlobError{m.Volumes[i].BlobID}
		}
		m.Volumes[i].Size, m.Volumes[i].SHA256 = b.Size, b.SHA256
	}
	return &m, nil
}

// requestResume queues a stopped or lost Run for a new placement.
func (s *Server) requestResume(ctx context.Context, tx pgx.Tx, tenantID, runID string, input *proto.Input, why string) error {
	var in any
	if input != nil {
		in = input
	}
	// A resumed Run is not finished, whatever it was: retention must not
	// treat its blobs as those of a terminal Run. Without input, it keeps
	// what was pending (a migration's).
	_, err := tx.Exec(ctx, `UPDATE runs SET state = 'resuming', state_reason = $3, pending_input = coalesce($2, pending_input), updated_at = now(),
			state_changed_at = CASE WHEN state <> 'resuming' THEN now() ELSE state_changed_at END,
			exit_code = NULL, finished_at = NULL, needs_host_since = now(), waiting_since = NULL
		WHERE id = $1`, runID, in, why)
	if err != nil {
		return err
	}
	// Queued too, which frees any claim: a drainer's result, read while
	// the Run was still finished, would make it final again.
	if err := resetCostFinality(ctx, tx, runID); err != nil {
		return err
	}
	if err := enqueueCost(ctx, tx, runID, "state:"+StateResuming); err != nil {
		return err
	}
	if err := addEvent(ctx, tx, tenantID, runID, 0, "state", map[string]any{"state": StateResuming, "reason": why}); err != nil {
		return err
	}
	return noteStage(ctx, tx, runID)
}
