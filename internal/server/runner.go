package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/marcioapm/lux/internal/hostboot"
	"github.com/marcioapm/lux/internal/ids"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
	"github.com/marcioapm/lux/internal/store"
)

func (s *Server) runnerRoutes(mux *http.ServeMux) {
	mux.Handle("GET /runner/v1/ws", s.wrap(s.serveRunnerWS))
	mux.Handle("POST /runner/v1/poll", s.wrap(s.servePoll))
	mux.Handle("GET /runner/v1/network", s.wrap(s.serveNetwork))
	mux.Handle("PUT /runner/v1/blobs/{id}", s.wrap(s.serveBlobUpload))
	mux.Handle("POST /runner/v1/blobs/{id}/upload", s.wrap(s.serveBlobUploadStart))
	mux.Handle("POST /runner/v1/blobs/{id}/complete", s.wrap(s.serveBlobUploadComplete))
	mux.Handle("GET /runner/v1/blobs/{id}", s.wrap(s.serveRunnerBlobDownload))
	mux.Handle("GET /runner/v1/bin/manifest", s.wrap(s.serveRunnerBinManifest))
	mux.Handle("GET /runner/v1/bin/{osArch}/{name}", s.wrap(s.serveRunnerBin))
	// No auth: it carries no secret, and a static host needs it before it
	// has a host token (curl ... | sudo env LUX_HOST_TOKEN=... bash).
	mux.Handle("GET /runner/v1/bootstrap.sh", s.wrap(s.serveBootstrap))
}

// serveBootstrap is GET /runner/v1/bootstrap.sh: the boot script a static
// host runs to install lux-runner as a systemd service. It takes
// LUX_URL, LUX_HOST_TOKEN, LUX_HOST_NAME, LUX_EC2_IMDS and
// LUX_RUNNER_MEMORY from its own
// environment (unauthenticated here: it carries no secret, only how to
// find one).
func (s *Server) serveBootstrap(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Content-Type", "text/x-shellscript")
	_, err := w.Write([]byte(hostboot.Bootstrap()))
	return err
}

// registerHost records a runner's hello: creates the host row on first
// contact, refreshes it otherwise, and reconciles which placements it should
// still be running.
func (s *Server) registerHost(ctx context.Context, tok *hostToken, h proto.Hello) (proto.Welcome, error) {
	if h.ProtocolVersion != proto.Version {
		return proto.Welcome{}, fmt.Errorf("incompatible runner: protocol %d, luxd speaks %d", h.ProtocolVersion, proto.Version)
	}
	if h.Name == "" {
		return proto.Welcome{}, errors.New("runner has no name")
	}
	labels := map[string]string{}
	for k, v := range tok.Labels {
		labels[k] = v
	}
	for k, v := range h.Labels {
		labels[k] = v
	}
	// What the host is and offers, from the runner itself: never a
	// configured label.
	delete(labels, "nested")
	if h.Nested {
		labels["nested"] = "true"
	}
	labels["arch"] = h.Arch
	labels["name"] = h.Name

	var w proto.Welcome
	w.LeaseSeconds = s.cfg.LeaseDuration.Seconds()
	w.ControlPlanePorts = slices.Clone(s.cfg.ControlPlanePorts)
	var outdatedDrained []string
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		var hostID string
		// created: a static host's first registration, its row made ready.
		var created bool
		// The events after every row lock: event streams come last.
		var later laterEvents
		err := tx.QueryRow(ctx, `SELECT id FROM hosts
			WHERE coalesce(tenant_id, '') = coalesce($1, '') AND name = $2 AND state <> 'terminated'`,
			tok.TenantID, h.Name).Scan(&hostID)
		caches := map[string]any{"images": h.Images, "gitMirrors": h.GitMirrors}
		versions := map[string]any{"runner": h.RunnerVersion, "shim": h.ShimVersion, "podman": h.PodmanVersion, "protocol": h.ProtocolVersion}
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			// A provisioned host may already have a row, created when luxd
			// asked the provider for it; match it by provider id.
			if h.ProviderID != "" {
				err = tx.QueryRow(ctx, `UPDATE hosts SET name = $2
					WHERE provider_id = $1 AND state = 'provisioning' RETURNING id`, h.ProviderID, h.Name).Scan(&hostID)
				if err != nil && !errors.Is(err, pgx.ErrNoRows) {
					return err
				}
			}
			if hostID == "" {
				created = true
				hostID = ids.New(ids.Host)
				if tok.TenantID != nil {
					if err := checkHostQuota(ctx, tx, *tok.TenantID); err != nil {
						return err
					}
				}
				// A static pool's default prices, if it has them, are the
				// new host's own from now on (changing the defaults later
				// does not reprice it).
				if _, err := tx.Exec(ctx, `INSERT INTO hosts (id, tenant_id, pool_id, token_id, name, state, hourly_price, price_currency, transfer_prices)
					SELECT $1, $2, $3, $4, $5, 'ready', p.hourly_price, p.price_currency, p.transfer_prices
					FROM (VALUES (1)) v LEFT JOIN pools p ON p.id = $3 AND NOT p.retired`,
					hostID, tok.TenantID, tok.PoolID, tok.ID, h.Name); err != nil {
					return err
				}
			}
		case err != nil:
			return err
		}
		// Un-drain a host drained for outdated binaries once its binaries
		// match again (its restart's ExecStartPre re-downloaded them):
		// remove only the "outdated" cause. FOR UPDATE holds the row until
		// this transaction commits, so a concurrent drainHost or deletePool
		// cannot add a cause the UPDATE below would then overwrite.
		var wasDraining, registering bool
		var causes []string
		var wasState string
		if err := tx.QueryRow(ctx, `SELECT draining, drain_causes, registered_at IS NULL, state FROM hosts WHERE id = $1 FOR NO KEY UPDATE`, hostID).Scan(&wasDraining, &causes, &registering, &wasState); err != nil {
			return err
		}
		undrainOutdated := wasDraining && slices.Contains(causes, causeOutdated) && s.binariesMatch(h.Arch, h.RunnerSHA256, h.ShimSHA256)
		if undrainOutdated {
			causes = slices.DeleteFunc(causes, func(c string) bool { return c == causeOutdated })
		}
		draining := len(causes) > 0
		var priced bool
		err = tx.QueryRow(ctx, `UPDATE hosts SET
				drain_causes = $9,
				draining = $10,
				state = CASE WHEN $10 THEN 'draining' ELSE 'ready' END,
				state_reason = CASE WHEN $10 THEN state_reason ELSE '' END,
				drain_requested_at = CASE WHEN $10 THEN drain_requested_at ELSE NULL END,
				exit_requested_at = CASE WHEN $10 THEN exit_requested_at ELSE NULL END,
				labels = $2, arch = $3, capacity = $4, versions = $5, caches = $6,
				local_snapshots = $7, provider_id = coalesce(nullif($8, ''), provider_id),
				capabilities = $11, capacity_epoch = capacity_epoch + 1,
				registered_at = coalesce(registered_at, now()),
				provisioned_at = coalesce(provisioned_at, now()),
				last_heartbeat = now(), lost_at = NULL
			WHERE id = $1
			RETURNING hourly_price IS NOT NULL
				OR EXISTS (SELECT 1 FROM host_rates r WHERE r.host_id = $1 AND r.family = 'compute' AND r.valid_to IS NULL AND r.source = 'static')`,
			hostID, labels, h.Arch, h.Capacity, versions, caches, nonNil(h.LocalSnapshots), h.ProviderID, nonNil(causes), draining, nonNil(h.Capabilities)).Scan(&priced)
		if err != nil {
			return err
		}
		// A priced static host: a changed capacity opens a new rate period
		// (its first, at registration, from the instant it registered). A
		// host with no price and no static period has nothing to sync.
		if priced {
			if err := syncStaticRate(ctx, tx, hostID, registering); err != nil {
				return err
			}
		}
		if err := syncProviderCapacity(ctx, tx, hostID, registering); err != nil {
			return err
		}
		// A first period opened here starts at registration, before any
		// hour or Run of the host, or now (capacity first advertised later),
		// which no final Run reaches: nothing to rebuild.
		if _, err := syncStaticPublicIP(ctx, tx, hostID, registering); err != nil {
			return err
		}
		if registering {
			d := map[string]any{"name": h.Name, "arch": h.Arch, "runner": h.RunnerVersion}
			if h.ProviderID != "" {
				d["providerId"] = h.ProviderID
			}
			later.host(ctx, tx, hostID, evRegistered, d)
			later.hostPool(ctx, tx, hostID, evHostRegistered, map[string]any{"host": hostID, "name": h.Name})
		}
		if created {
			wasState = "new"
		}
		if !draining && wasState != "ready" {
			later.host(ctx, tx, hostID, evReady, map[string]any{"from": wasState})
		}
		if undrainOutdated {
			if _, err := tx.Exec(ctx, `UPDATE host_messages SET acked_at = now()
				WHERE host_id = $1 AND type = $2 AND acked_at IS NULL`, hostID, proto.MsgExit); err != nil {
				return err
			}
		}
		if !draining {
			// A static host's Runs finish undisturbed and the reaper sends
			// MsgExit once none are left; a provisioned host is replaced by
			// the pool once it is idle.
			if outdatedDrained, err = s.drainIfOutdated(ctx, tx, &later, hostID, h.Arch, h.RunnerSHA256, h.ShimSHA256); err != nil {
				return err
			}
		}
		w.HostID = hostID
		if w.Network, w.HostNet, err = s.hostNetwork(ctx, tx, hostID); err != nil {
			return err
		}
		return later.write()
	})
	if err == nil {
		// Reconciliation discovers Runs anew after registration commits.
		err = retryHostPlacements(ctx, func() error {
			return s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
				rows, err := tx.Query(ctx, `SELECT DISTINCT run_id FROM placements
					WHERE host_id = $1 AND state IN `+livePlacementStates+` ORDER BY run_id`, w.HostID)
				if err != nil {
					return err
				}
				runs, err := pgx.CollectRows(rows, pgx.RowTo[string])
				if err != nil {
					return err
				}
				if err := lockReaperRuns(ctx, tx, runs); err != nil {
					return err
				}
				rows, err = tx.Query(ctx, `SELECT host_id FROM (
					SELECT $1::text AS host_id
					UNION SELECT host_id FROM placements WHERE run_id = ANY($2)
				) all_hosts ORDER BY host_id`, w.HostID, runs)
				if err != nil {
					return err
				}
				hosts, err := pgx.CollectRows(rows, pgx.RowTo[string])
				if err != nil {
					return err
				}
				for _, host := range hosts {
					if err := lockCostHost(ctx, tx, host); err != nil {
						return err
					}
				}
				if _, err := tx.Exec(ctx, `SELECT 1 FROM hosts WHERE id = $1 FOR NO KEY UPDATE`, w.HostID); err != nil {
					return err
				}
				return s.reconcileHostPlacements(ctx, tx, w.HostID, h.Live, runs, &w)
			})
		})
	}
	if err == nil {
		s.Kick()
		s.notifyAll(outdatedDrained)
	}
	return w, err
}

var errHostPlacementsChanged = errors.New("host placements changed during reconciliation")

func retryHostPlacements(ctx context.Context, fn func() error) error {
	for {
		err := fn()
		if !errors.Is(err, errHostPlacementsChanged) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (s *Server) reconcileHostPlacements(ctx context.Context, tx pgx.Tx, hostID string, reported []proto.LivePlacement, runs []string, w *proto.Welcome) error {
	// A new assignment after discovery has no Run lock. Retry discovery
	// without taking a Run lock after a host lock.
	rows, err := tx.Query(ctx, `SELECT run_id, epoch, state, net_classes FROM placements
		WHERE host_id = $1 AND state IN `+livePlacementStates+` ORDER BY run_id`, hostID)
	if err != nil {
		return err
	}
	live := []proto.LivePlacement{}
	for rows.Next() {
		var lp proto.LivePlacement
		// Usage carries only the classes luxd recorded: the floor a
		// re-adopted placement's counters continue from.
		var net map[string]proto.NetBytes
		if err := rows.Scan(&lp.RunID, &lp.Epoch, &lp.State, &net); err != nil {
			rows.Close()
			return err
		}
		if len(net) > 0 {
			lp.Usage = &proto.Usage{Net: net}
		}
		live = append(live, lp)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	locked := make(map[string]bool, len(runs))
	for _, id := range runs {
		locked[id] = true
	}
	for _, lp := range live {
		if !locked[lp.RunID] {
			return errHostPlacementsChanged
		}
	}
	w.Live = live
	have := map[string]int{}
	for _, lp := range reported {
		have[lp.RunID] = lp.Epoch
	}
	var later laterEvents
	var renew []string
	var renewEpochs []int
	for _, lp := range live {
		if e, ok := have[lp.RunID]; ok && e == lp.Epoch {
			renew = append(renew, lp.RunID)
			renewEpochs = append(renewEpochs, lp.Epoch)
			continue
		}
		if lp.State == "assigned" {
			continue
		}
		if err := s.placementLost(ctx, tx, lp.RunID, lp.Epoch, "runner restarted without the container", &later); err != nil {
			return err
		}
	}
	// A Hello listing a placement the host holds at its current epoch is
	// as good as a heartbeat for its lease: the runner is back and running
	// it. Without this a luxd restart shorter than aliveGap (no gap, no
	// grace) loses placements whose runner reconnected late in its backoff
	// and heartbeats only an interval later. Under the Run locks the reaper
	// takes, so a reap cannot judge the lease from before this renewal.
	if err := s.renewHeldLeases(ctx, tx, hostID, renew, renewEpochs); err != nil {
		return err
	}
	return later.write()
}

// renewHeldLeases renews for a lease the placements (runs[i], epochs[i])
// that hostID holds in a live state; any other candidate is left alone.
func (s *Server) renewHeldLeases(ctx context.Context, tx pgx.Tx, hostID string, runs []string, epochs []int) error {
	if len(runs) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `UPDATE placements p SET lease_expires_at = now() + $2::interval
		FROM unnest($3::text[], $4::int[]) AS u(run_id, epoch)
		WHERE p.run_id = u.run_id AND p.epoch = u.epoch AND p.host_id = $1
		  AND p.state IN `+livePlacementStates,
		hostID, interval(s.cfg.LeaseDuration), runs, epochs)
	return err
}

// syncProviderCapacity splits only the open provider period. A price fetched
// after registration cannot price the time before that fetch.
func syncProviderCapacity(ctx context.Context, tx pgx.Tx, hostID string, registering bool) error {
	_, err := tx.Exec(ctx, `WITH host AS (
		SELECT h.id, h.registered_at, h.market, h.instance_type,
			coalesce((h.capacity->>'cpus')::float8, 0) AS cpus,
			coalesce((h.capacity->>'memory')::int8, 0) AS memory,
			p.provider, h.launch_template->>'region' AS region
		FROM hosts h JOIN pools p ON p.id = h.pool_id
		WHERE h.id = $1 AND h.provision_requested_at IS NOT NULL AND h.provider_id IS NOT NULL
			AND p.provider <> 'static' AND h.terminated_at IS NULL
	), at AS (SELECT clock_timestamp() AS instant),
		closed AS (
			UPDATE host_rates r SET valid_to = (SELECT instant FROM at)
			FROM host h WHERE r.host_id = h.id AND r.family = 'compute' AND r.valid_to IS NULL
				AND r.valid_from < (SELECT instant FROM at)
				AND (r.cap_cpus <> h.cpus OR r.cap_memory <> h.memory)
			RETURNING r.host_id, r.per_hour, r.currency, r.source
		)
	INSERT INTO host_rates (host_id, valid_from, per_hour, currency, cap_cpus, cap_memory, source)
	SELECT h.id, (SELECT instant FROM at), c.per_hour, c.currency, h.cpus, h.memory, c.source
	FROM closed c JOIN host h ON h.id = c.host_id
	UNION ALL
	SELECT h.id, h.registered_at, pc.per_hour, pc.currency, h.cpus, h.memory, h.provider || '-pricing'
	FROM host h JOIN price_cache pc ON pc.provider = h.provider AND pc.region = h.region
		AND pc.instance_type = h.instance_type AND pc.os = 'Linux'
	WHERE $2 AND h.market = 'on-demand' AND pc.fetched_at <= h.registered_at
		AND (h.cpus > 0 OR h.memory > 0)
		AND NOT EXISTS (SELECT 1 FROM host_rates r WHERE r.host_id = h.id AND r.family = 'compute' AND r.valid_to IS NULL)
		AND NOT EXISTS (SELECT 1 FROM closed)`, hostID, registering)
	return err
}

func nonNil[T any](v []T) []T {
	if v == nil {
		return []T{}
	}
	return v
}

// handleReport applies one runner report and returns the reply frame.
func (s *Server) handleReport(ctx context.Context, hostID string, f proto.Frame) proto.Frame {
	var refused bool
	var err error
	var networkVersion string
	if f.Type == proto.MsgHeartbeat {
		var hb proto.Heartbeat
		err = json.Unmarshal(f.Data, &hb)
		if err == nil {
			err = s.heartbeatVersion(ctx, hostID, hb, &networkVersion)
		}
	} else {
		refused, err = s.applyReport(ctx, hostID, f)
	}
	if err != nil {
		var stale *staleError
		if errors.As(err, &stale) {
			return proto.Frame{Type: proto.MsgNack, ID: f.ID, RunID: f.RunID, Epoch: f.Epoch,
				Data: proto.Marshal(proto.Nack{Error: err.Error(), Stale: true})}
		}
		s.log.Warn("report failed", "type", f.Type, "run", f.RunID, "epoch", f.Epoch, "err", err)
		return proto.Frame{Type: proto.MsgNack, ID: f.ID, RunID: f.RunID, Epoch: f.Epoch,
			Data: proto.Marshal(proto.Nack{Error: err.Error()})}
	}
	ack := proto.Frame{Type: proto.MsgAck, ID: f.ID, RunID: f.RunID, Epoch: f.Epoch}
	var a proto.Ack
	if f.Type == proto.MsgHeartbeat {
		a.NetworkVersion = networkVersion
	}
	a.Refused = refused
	if a != (proto.Ack{}) {
		ack.Data = proto.Marshal(a)
	}
	return ack
}

type staleError struct {
	runID          string
	epoch, current int
}

func (e *staleError) Error() string {
	return fmt.Sprintf("stale epoch %d for %s (current %d)", e.epoch, e.runID, e.current)
}

// applyReport applies one report. refused: a snapshot.done or
// artifact.published that was not recorded (see applySnapshotDone,
// applyArtifactPublished).
func (s *Server) applyReport(ctx context.Context, hostID string, f proto.Frame) (refused bool, err error) {
	switch f.Type {
	case proto.MsgHeartbeat:
		var hb proto.Heartbeat
		if err := json.Unmarshal(f.Data, &hb); err != nil {
			return false, err
		}
		return false, s.heartbeat(ctx, hostID, hb)
	case proto.MsgHello:
		return false, errors.New("hello after welcome")
	case proto.MsgHostEvicting:
		var ev proto.Evicting
		if err := json.Unmarshal(f.Data, &ev); err != nil {
			return false, err
		}
		return false, s.hostEvicting(ctx, hostID, ev)
	}

	var kicked bool
	var notifyHost string
	err = s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		notifyHost, refused = "", false
		// Fencing: every report about a Run must carry the epoch of its
		// current placement, on this host.
		var tenantID, placementHost, placementState string
		var current int
		err := tx.QueryRow(ctx, `SELECT r.tenant_id, r.current_epoch, coalesce(p.host_id, ''), coalesce(p.state, '')
			FROM runs r LEFT JOIN placements p ON p.run_id = r.id AND p.epoch = $2
			WHERE r.id = $1 FOR UPDATE OF r`, f.RunID, f.Epoch).Scan(&tenantID, &current, &placementHost, &placementState)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("unknown run %s", f.RunID)
		}
		if err != nil {
			return err
		}
		// A placement luxd gave up on stays given up: a host that comes back
		// after being declared lost cannot revive it.
		if placementHost != hostID || placementState == "lost" {
			return &staleError{f.RunID, f.Epoch, current}
		}
		// Snapshots, checkpoints, published artifacts and uploads from an
		// older placement on this host are still wanted: they are that
		// placement's final state. Status and adapter events are not.
		if f.Epoch != current && f.Type != proto.MsgSnapshotDone && f.Type != proto.MsgArtifactPublished && f.Type != proto.MsgCheckpointReady {
			return &staleError{f.RunID, f.Epoch, current}
		}
		switch f.Type {
		case proto.MsgStatus:
			var st proto.Status
			if err := json.Unmarshal(f.Data, &st); err != nil {
				return err
			}
			// A start's progress frees no capacity and queues no Run.
			kicked = st.State != "starting"
			return s.applyStatus(ctx, tx, tenantID, f.RunID, f.Epoch, st)
		case proto.MsgAdapterEvent:
			var ev proto.AdapterEvent
			if err := json.Unmarshal(f.Data, &ev); err != nil {
				return err
			}
			return s.applyAdapterEvent(ctx, tx, tenantID, f.RunID, f.Epoch, ev)
		case proto.MsgSnapshotDone:
			var sd proto.SnapshotDone
			if err := json.Unmarshal(f.Data, &sd); err != nil {
				return err
			}
			kicked = true
			refused, err = s.applySnapshotDone(ctx, tx, tenantID, hostID, f.RunID, f.Epoch, current, sd)
			return err
		case proto.MsgSnapshotLive:
			var sl proto.SnapshotLive
			if err := json.Unmarshal(f.Data, &sl); err != nil {
				return err
			}
			refused, err = s.applySnapshotLive(ctx, tx, tenantID, hostID, f.RunID, f.Epoch, sl)
			return err
		case proto.MsgCheckpointReady:
			var cp proto.CheckpointReady
			if err := json.Unmarshal(f.Data, &cp); err != nil {
				return err
			}
			refused, err = applyCheckpointReady(ctx, tx, tenantID, hostID, f.RunID, f.Epoch, cp)
			return err
		case proto.MsgArtifactPublished:
			var ap proto.ArtifactPublished
			if err := json.Unmarshal(f.Data, &ap); err != nil {
				return err
			}
			refused, err = applyArtifactPublished(ctx, tx, tenantID, hostID, f.RunID, f.Epoch, ap)
			return err
		case proto.MsgRunEvent:
			var ev proto.RunEvent
			if err := json.Unmarshal(f.Data, &ev); err != nil {
				return err
			}
			switch ev.Type {
			case "git.push":
				if err := recordPushes(ctx, tx, f.RunID, ev.Data); err != nil {
					return err
				}
			case proto.EvGitClone:
				cred, err := dropFailedRepo(ctx, tx, f.RunID, ev.Data)
				if err != nil {
					return err
				}
				if cred != "" {
					ev.Data["droppedSecret"] = cred
				}
			case "image.built":
				if err := recordImageResolved(ctx, tx, f.RunID, ev.Data); err != nil {
					return err
				}
			case proto.EvSyncDone:
				h, err := restartAfterSync(ctx, tx, tenantID, f.RunID, f.Epoch, ev.Data)
				if err != nil {
					return err
				}
				notifyHost = cmp.Or(h, notifyHost)
			case proto.RunEvSessionLost:
				// The lost session is no longer the Run's: a resume before
				// the new one is reported starts afresh, not --resume.
				lost, _ := ev.Data["sessionId"].(string)
				if _, err := tx.Exec(ctx, `UPDATE runs SET session_id = '' WHERE id = $1 AND session_id = $2 AND $2 <> ''`,
					f.RunID, lost); err != nil {
					return err
				}
			case proto.EvServerState:
				// The runner's own account, applied to the server's state:
				// not stored as the event it came as.
				return applyServerState(ctx, tx, tenantID, f.RunID, f.Epoch, ev.Data)
			case proto.EvDiskExceeded:
				if _, err := s.requestStop(ctx, tx, tenantID, f.RunID, "disk"); err != nil {
					return err
				}
				notifyHost = hostID
			case proto.EvDiskPressureStop:
				if _, err := s.requestStop(ctx, tx, tenantID, f.RunID, stopDiskPressure); err != nil {
					return err
				}
				if ev.Data == nil {
					ev.Data = map[string]any{}
				}
				ev.Data["reason"] = diskPressureStopReason(ev.Data)
				notifyHost = hostID
			}
			return addEvent(ctx, tx, tenantID, f.RunID, f.Epoch, ev.Type, ev.Data)
		}
		return fmt.Errorf("unknown report type %q", f.Type)
	})
	if err == nil && kicked {
		s.Kick()
	}
	if err == nil && notifyHost != "" {
		s.hub.Notify(notifyHost)
	}
	return refused, err
}

func (s *Server) heartbeat(ctx context.Context, hostID string, hb proto.Heartbeat) error {
	return s.heartbeatVersion(ctx, hostID, hb, new(string))
}

func (s *Server) heartbeatVersion(ctx context.Context, hostID string, hb proto.Heartbeat, version *string) error {
	n := len(hb.Leases)
	runs, epochs := make([]string, n), make([]int, n)
	mem, disk, cpu := make([]int64, n), make([]int64, n), make([]float64, n)
	pids := make([]int, n)
	rx, tx_ := make([]int64, n), make([]int64, n)
	curMem, curPids := make([]int64, n), make([]int, n)
	// Absent from older runners and without PSI: NULL, never 0.
	peakCPU, cpuNow := make([]*float64, n), make([]*float64, n)
	cpuStall, memStall, memFull, ioStall, ioFull := make([]*float64, n), make([]*float64, n), make([]*float64, n), make([]*float64, n), make([]*float64, n)
	nets := make([]map[string]proto.NetBytes, n)
	for i, l := range hb.Leases {
		runs[i], epochs[i] = l.RunID, l.Epoch
		nets[i] = map[string]proto.NetBytes{}
		if l.Usage != nil && len(l.Usage.Net) > 0 {
			nets[i] = l.Usage.Net
		}
		if u := l.Usage; u != nil {
			mem[i], disk[i], pids[i], cpu[i], rx[i], tx_[i] = u.PeakMemoryBytes, u.PeakDiskBytes, u.PeakPids, u.CPUSeconds, u.NetRxBytes, u.NetTxBytes
			curMem[i], curPids[i] = u.MemoryBytes, u.Pids
			peakCPU[i], cpuNow[i] = u.PeakCPUCores, u.CPUCores
			cpuStall[i], memStall[i], memFull[i], ioStall[i], ioFull[i] = u.CPUStallSeconds, u.MemoryStallSeconds, u.MemoryFullStallSeconds, u.IOStallSeconds, u.IOFullStallSeconds
		}
	}
	var outdatedDrained []string
	// A heartbeat without usage (the runner could not read its host's) says
	// nothing about pressure: the stored state stands until one with usage.
	var pressure *proto.DiskPressure
	pressureKnown := hb.Usage != nil
	pressureEnded := false
	if pressureKnown {
		pressure = hb.Usage.DiskPressure
	}
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		// The events after every row lock: event streams come last.
		var later laterEvents
		var back bool
		var was *proto.DiskPressure
		var hostNet map[string]proto.NetBytes
		if hb.Usage != nil {
			hostNet = hb.Usage.Net
		}
		var unclassified bool
		if err := tx.QueryRow(ctx, `WITH old AS (SELECT id, state, disk_pressure FROM hosts WHERE id = $1 FOR NO KEY UPDATE)
			UPDATE hosts SET last_heartbeat = now(),
			state = CASE WHEN hosts.state = 'lost' THEN (CASE WHEN draining THEN 'draining' ELSE 'ready' END) ELSE hosts.state END,
			caches = jsonb_set(caches, '{gitMirrors}', $2),
			disk_pressure = CASE WHEN $4 THEN $3 ELSE hosts.disk_pressure END,
			host_net_classes = CASE WHEN $5::jsonb IS NULL OR $5::jsonb = '{}' THEN hosts.host_net_classes ELSE lux_net_max(hosts.host_net_classes, $5::jsonb) END
			FROM old WHERE hosts.id = old.id
			RETURNING old.state = 'lost' AND hosts.state = 'ready', old.disk_pressure, coalesce(hosts.net_classes->>'version', ''),
				hosts.net_classes IS NULL`, hostID, nonNil(hb.GitMirrors), pressure, pressureKnown, hostNet).Scan(&back, &was, version, &unclassified); err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// The version hostNetwork serves: provisional classes' while none
		// are stored.
		if unclassified {
			if v, err := provisionalVersion(ctx, tx, hostID); err != nil {
				return err
			} else if v != "" {
				*version = v
			}
		}
		// Back from lost (a network blip longer than the lease).
		if back {
			later.host(ctx, tx, hostID, evReady, map[string]any{"from": "lost"})
		}
		if pressureKnown {
			diskPressureEvents(ctx, tx, &later, hostID, was, pressure)
			pressureEnded = was != nil && pressure == nil
		}
		if err := forgetMissingCopies(ctx, tx, hostID, hb.LocalSnapshots); err != nil {
			return err
		}
		// A host already draining (for any reason) is left alone: never
		// re-drained here, and its reason is not this heartbeat's to change.
		var arch string
		var draining bool
		if err := tx.QueryRow(ctx, `SELECT arch, draining FROM hosts WHERE id = $1`, hostID).Scan(&arch, &draining); err != nil {
			return err
		}
		if !draining {
			var err error
			if outdatedDrained, err = s.drainIfOutdated(ctx, tx, &later, hostID, arch, hb.RunnerSHA256, hb.ShimSHA256); err != nil {
				return err
			}
		}
		if n > 0 {
			// Leases renewed and usage peaks raised for every placement at once.
			_, err := tx.Exec(ctx, `UPDATE placements p SET
					net_classes       = CASE WHEN u.net = '{}' THEN p.net_classes ELSE lux_net_max(p.net_classes, u.net) END,
					lease_expires_at  = now() + $2::interval,
					peak_memory_bytes = greatest(p.peak_memory_bytes, nullif(u.mem, 0)),
					peak_disk_bytes   = greatest(p.peak_disk_bytes, nullif(u.disk, 0)),
					peak_pids         = greatest(p.peak_pids, nullif(u.pids, 0)),
					cpu_seconds       = greatest(p.cpu_seconds, nullif(u.cpu, 0)),
					net_rx_bytes      = greatest(p.net_rx_bytes, nullif(u.rx, 0)),
					net_tx_bytes      = greatest(p.net_tx_bytes, nullif(u.tx, 0)),
					peak_cpu_cores            = greatest(p.peak_cpu_cores, u.peak_cpu),
					cpu_stall_seconds         = greatest(p.cpu_stall_seconds, u.cpu_stall),
					memory_stall_seconds      = greatest(p.memory_stall_seconds, u.mem_stall),
					memory_full_stall_seconds = greatest(p.memory_full_stall_seconds, u.mem_full),
					io_stall_seconds          = greatest(p.io_stall_seconds, u.io_stall),
					io_full_stall_seconds     = greatest(p.io_full_stall_seconds, u.io_full)
				FROM unnest($3::text[], $4::int[], $5::bigint[], $6::bigint[], $7::int[], $8::float8[], $9::bigint[], $10::bigint[],
						$11::float8[], $12::float8[], $13::float8[], $14::float8[], $15::float8[], $16::float8[], $17::jsonb[])
					AS u(run_id, epoch, mem, disk, pids, cpu, rx, tx, peak_cpu, cpu_stall, mem_stall, mem_full, io_stall, io_full, net)
				WHERE p.run_id = u.run_id AND p.epoch = u.epoch AND p.host_id = $1
				  AND p.state IN `+livePlacementStates,
				hostID, interval(s.cfg.LeaseDuration), runs, epochs, mem, disk, pids, cpu, rx, tx_,
				peakCPU, cpuStall, memStall, memFull, ioStall, ioFull, nets)
			if err != nil {
				return err
			}
		}
		// History: the host's sample, and one per live placement (current
		// levels, cumulative counters).
		s.sample(ctx, tx, func(tx pgx.Tx) error {
			if err := sampleHost(ctx, tx, hostID, hb.Usage, hb.Runner); err != nil {
				return err
			}
			// The host's own counters, on the sample that saw them change.
			if _, err := tx.Exec(ctx, `WITH changed AS (UPDATE hosts SET net_sampled = host_net_classes
					WHERE id = $1 AND host_net_classes IS DISTINCT FROM net_sampled RETURNING host_net_classes)
				UPDATE host_samples SET net_classes = (SELECT host_net_classes FROM changed)
				WHERE host_id = $1 AND res = 0 AND at = now() AND EXISTS (SELECT 1 FROM changed)`, hostID); err != nil || n == 0 {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO placement_samples (run_id, epoch, tenant_id, res, at, cpu_seconds, mem_bytes, disk_bytes, pids, net_rx, net_tx,
					peak_cpu_cores, cpu_stall, mem_stall, mem_full_stall, io_stall, io_full_stall, net_classes)
				SELECT p.run_id, p.epoch, p.tenant_id, 0, now(), nullif(u.cpu, 0), nullif(u.mem, 0), nullif(u.disk, 0), nullif(u.pids, 0),
					nullif(u.rx, 0), nullif(u.tx, 0), u.cpu_now, u.cpu_stall, u.mem_stall, u.mem_full, u.io_stall, u.io_full,
					CASE WHEN p.net_classes IS DISTINCT FROM p.net_sampled THEN p.net_classes END
				FROM unnest($2::text[], $3::int[], $4::bigint[], $5::bigint[], $6::int[], $7::float8[], $8::bigint[], $9::bigint[],
						$10::float8[], $11::float8[], $12::float8[], $13::float8[], $14::float8[], $15::float8[])
					AS u(run_id, epoch, mem, disk, pids, cpu, rx, tx, cpu_now, cpu_stall, mem_stall, mem_full, io_stall, io_full)
				JOIN placements p ON p.run_id = u.run_id AND p.epoch = u.epoch AND p.host_id = $1 AND p.state IN `+livePlacementStates+`
				ON CONFLICT DO NOTHING`,
				hostID, runs, epochs, curMem, disk, curPids, cpu, rx, tx_, cpuNow, cpuStall, memStall, memFull, ioStall, ioFull)
			if err != nil {
				return err
			}
			// The counters just sampled are the baseline for the next sample.
			_, err = tx.Exec(ctx, `UPDATE placements SET net_sampled = net_classes
				WHERE host_id = $1 AND run_id = ANY($2) AND state IN `+livePlacementStates+` AND net_classes IS DISTINCT FROM net_sampled`, hostID, runs)
			return err
		})
		return later.write()
	})
	if err == nil {
		s.notifyAll(outdatedDrained)
		// Pressure ended: Runs waiting on this host may fit now.
		if pressureEnded {
			s.Kick()
		}
	}
	return err
}

// diskPressureEvents records the start and end of a host's disk pressure
// (host.disk_pressure, host.disk_pressure_ended), and a change of whether
// the runner finds relief, from the previous heartbeat's state was to now's.
func diskPressureEvents(ctx context.Context, tx pgx.Tx, later *laterEvents, hostID string, was, now *proto.DiskPressure) {
	switch {
	case was == nil && now != nil, was != nil && now != nil && was.NoRelief != now.NoRelief:
		later.host(ctx, tx, hostID, evDiskPressure, diskPressureData(now))
	case was != nil && now == nil:
		later.host(ctx, tx, hostID, evDiskPressureEnded, map[string]any{"reason": "free disk back at its recovery mark"})
	}
}

func diskPressureData(p *proto.DiskPressure) map[string]any {
	return map[string]any{"reason": diskPressureReason(p), "freeBytes": p.FreeBytes, "lowFreeBytes": p.LowFreeBytes,
		"recoverFreeBytes": p.RecoverFreeBytes, "noRelief": p.NoRelief}
}

// diskPressureReason is e.g. "disk pressure: 4.1 GiB free, below 5%".
func diskPressureReason(p *proto.DiskPressure) string {
	r := fmt.Sprintf("disk pressure: %s free, below %s", spec.BytesText(p.FreeBytes), p.LowFree)
	if p.NoRelief {
		r += "; nothing to reclaim and no Run over its disk limit"
	}
	return r
}

// sample writes history in a savepoint of a heartbeat's transaction: a
// sample that cannot be written is logged and lost, never a reason to
// fail the heartbeat (and lose its leases).
func (s *Server) sample(ctx context.Context, tx pgx.Tx, write func(pgx.Tx) error) {
	sp, err := tx.Begin(ctx)
	if err == nil {
		if err = write(sp); err == nil {
			err = sp.Commit(ctx)
		} else {
			_ = sp.Rollback(ctx)
		}
	}
	if err != nil && ctx.Err() == nil {
		s.log.Warn("history: sample not written", "err", err)
	}
}

// recordPushes keeps, per repository, the commit this Run pushed: the
// lease for its next push.
func recordPushes(ctx context.Context, tx pgx.Tx, runID string, data map[string]any) error {
	b, _ := json.Marshal(data["results"])
	var results []proto.PushResult
	if err := json.Unmarshal(b, &results); err != nil {
		return err
	}
	pushed := map[string]string{}
	for _, r := range results {
		if r.Status == "pushed" || r.Status == "up-to-date" {
			pushed[r.Repo] = r.Commit
		}
	}
	if len(pushed) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `UPDATE runs SET pushed = pushed || $2 WHERE id = $1`, runID, pushed)
	return err
}

// dropFailedRepo removes from the Run's spec a repository added on resume
// whose clone failed, so later resumes do not retry it and pushes do not
// list it. Only the one that request added: a name reused since stays. A
// credential nothing else uses leaves the spec and runs.secrets with it, so
// later resumes do not need its value; its name is returned.
func dropFailedRepo(ctx context.Context, tx pgx.Tx, runID string, data map[string]any) (string, error) {
	repo, _ := data["repo"].(string)
	req, _ := data["requestId"].(string)
	if data["status"] != "failed" || req == "" {
		return "", nil
	}
	var sp spec.RunSpec
	var refs []spec.SecretRef
	if err := tx.QueryRow(ctx, `SELECT spec, secrets FROM runs WHERE id = $1`, runID).Scan(&sp, &refs); err != nil {
		return "", err
	}
	dropped, cred := sp.DropRepository(repo, req)
	if !dropped {
		return "", nil
	}
	if cred != "" {
		refs = slices.DeleteFunc(refs, func(r spec.SecretRef) bool { return r.Name == cred })
	}
	// The pin of a dropped `from` repository goes too: its checkpoint is
	// reclaimable, and a re-add pins the one it resolves.
	if _, err := tx.Exec(ctx, `DELETE FROM git_checkpoint_refs WHERE run_id = $1 AND repo = $2`, runID, repo); err != nil {
		return "", err
	}
	_, err := tx.Exec(ctx, `UPDATE runs SET spec = $2, secrets = $3 WHERE id = $1`, runID, sp, refs)
	return cred, err
}

// recordImageResolved keeps a Run's first image build (every FROM pinned,
// and the image id), so later placements build the same thing. The first
// one reported wins.
func recordImageResolved(ctx context.Context, tx pgx.Tx, runID string, data map[string]any) error {
	b, _ := json.Marshal(data)
	var res proto.ImageResolution
	if err := json.Unmarshal(b, &res); err != nil || res.Containerfile == "" {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE runs SET image_resolved = $2 WHERE id = $1 AND image_resolved IS NULL`, runID, res)
	return err
}

// forgetMissingCopies clears host_copy for snapshots the host said it no
// longer holds: a host holds a Run's copy as of one epoch (its latest
// snapshot there), and nothing for Runs it does not list.
func forgetMissingCopies(ctx context.Context, tx pgx.Tx, hostID string, held []proto.LocalSnapshot) error {
	runs, epochs := make([]string, len(held)), make([]int, len(held))
	for i, h := range held {
		runs[i], epochs[i] = h.RunID, h.Epoch
	}
	_, err := tx.Exec(ctx, `UPDATE snapshots sn SET host_copy = false
		WHERE sn.host_id = $1 AND sn.host_copy
		  AND NOT EXISTS (SELECT 1 FROM unnest($2::text[], $3::int[]) AS h(run_id, epoch)
		                  WHERE h.run_id = sn.run_id AND h.epoch = sn.epoch)`, hostID, runs, epochs)
	return err
}

// recordUsage raises the placement's peaks; values only ever grow. Each
// parameter is cast to its column's type: an untyped $n in nullif(...) is
// inferred as int4, which rejects bytes above 2^31-1 and truncates seconds.
func recordUsage(ctx context.Context, tx pgx.Tx, runID string, epoch int, u *proto.Usage) error {
	_, err := tx.Exec(ctx, `UPDATE placements SET
			peak_memory_bytes = greatest(peak_memory_bytes, nullif($3::bigint, 0)),
			peak_disk_bytes   = greatest(peak_disk_bytes, nullif($4::bigint, 0)),
			peak_pids         = greatest(peak_pids, nullif($5::int, 0)),
			cpu_seconds       = greatest(cpu_seconds, nullif($6::float8, 0)),
			net_rx_bytes      = greatest(net_rx_bytes, nullif($7::bigint, 0)),
			net_tx_bytes      = greatest(net_tx_bytes, nullif($8::bigint, 0)),
			peak_cpu_cores            = greatest(peak_cpu_cores, $9::float8),
			cpu_stall_seconds         = greatest(cpu_stall_seconds, $10::float8),
			memory_stall_seconds      = greatest(memory_stall_seconds, $11::float8),
			memory_full_stall_seconds = greatest(memory_full_stall_seconds, $12::float8),
			io_stall_seconds          = greatest(io_stall_seconds, $13::float8),
			io_full_stall_seconds     = greatest(io_full_stall_seconds, $14::float8),
			net_classes               = lux_net_max(net_classes, $15::jsonb)
		WHERE run_id = $1 AND epoch = $2`,
		runID, epoch, u.PeakMemoryBytes, u.PeakDiskBytes, u.PeakPids, u.CPUSeconds, u.NetRxBytes, u.NetTxBytes,
		u.PeakCPUCores, u.CPUStallSeconds, u.MemoryStallSeconds, u.MemoryFullStallSeconds, u.IOStallSeconds, u.IOFullStallSeconds, u.Net)
	return err
}

// servePoll is the fallback transport: acks and reports in, pending
// messages and replies out. No live output in this mode.
func (s *Server) servePoll(w http.ResponseWriter, r *http.Request) error {
	tok, err := s.authHostToken(r)
	if err != nil {
		return err
	}
	var req struct {
		proto.Poll
		Hello *proto.Hello `json:"hello,omitempty"`
	}
	if err := readJSON(r, &req); err != nil {
		return err
	}
	var hostID string
	resp := proto.PollResponse{}
	if req.Hello != nil {
		welcome, err := s.registerHost(r.Context(), tok, *req.Hello)
		if err != nil {
			return errf(http.StatusBadRequest, "rejected", "%v", err)
		}
		hostID = welcome.HostID
		resp.Replies = append(resp.Replies, proto.Frame{Type: proto.MsgWelcome, Data: proto.Marshal(welcome)})
	} else {
		err := s.db.Tx(r.Context(), store.System(), func(tx pgx.Tx) error {
			return tx.QueryRow(r.Context(), `SELECT id FROM hosts WHERE token_id = $1 AND name = $2 AND state <> 'terminated'`,
				tok.ID, r.URL.Query().Get("name")).Scan(&hostID)
		})
		if err != nil {
			return errf(http.StatusConflict, "hello_required", "send hello first")
		}
	}
	s.hub.polled(hostID)
	for _, id := range req.Acks {
		if err := s.ackMessage(r.Context(), hostID, id); err != nil {
			return err
		}
	}
	for _, f := range req.Reports {
		resp.Replies = append(resp.Replies, s.handleReport(r.Context(), hostID, f))
	}
	msgs, err := s.pendingMessages(r.Context(), hostID, false)
	if err != nil {
		return err
	}
	resp.Messages = msgs
	writeJSON(w, http.StatusOK, resp)
	return nil
}

func addEvent(ctx context.Context, tx pgx.Tx, tenantID, runID string, epoch int, typ string, data map[string]any) error {
	if data == nil {
		data = map[string]any{}
	}
	var ep *int
	if epoch > 0 {
		ep = &epoch
	}
	_, err := tx.Exec(ctx, `INSERT INTO run_events (tenant_id, run_id, epoch, type, data) VALUES ($1, $2, $3, $4, $5)`,
		tenantID, runID, ep, typ, data)
	return err
}

// interval formats a duration for a Postgres interval parameter.
func interval(d time.Duration) string { return fmt.Sprintf("%f seconds", d.Seconds()) }

func msToTime(ms int64) *time.Time {
	if ms == 0 {
		return nil
	}
	t := time.UnixMilli(ms)
	return &t
}

// Bounds on a runner's image platforms: an OCI index lists a few dozen at
// most, each a short os/arch/variant.
const (
	maxImagePlatforms   = 64
	maxImagePlatformLen = 64
)

// platforms is a runner's image platform list as stored: NULL (keep what
// is stored) when it sent none, one outside the bounds above, or one with
// an entry Postgres text cannot hold (a NUL, invalid UTF-8), which would
// otherwise fail the status it came with.
func platforms(ps []string) []string {
	if len(ps) == 0 || len(ps) > maxImagePlatforms {
		return nil
	}
	for _, p := range ps {
		if p == "" || len(p) > maxImagePlatformLen || strings.ContainsRune(p, 0) || !utf8.ValidString(p) {
			return nil
		}
	}
	return ps
}

// hostEvicting: the host's provider takes it away soon (a spot
// interruption). Its Runs are preempted: each stops, snapshots, and resumes
// on another host (a provisioned pool launches one); nothing new is placed
// on it.
func (s *Server) hostEvicting(ctx context.Context, hostID string, ev proto.Evicting) error {
	var hosts []string
	err := retryHostPlacements(ctx, func() error {
		return s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
			var err error
			reason := "evicting: " + truncate(ev.Reason, 100)
			if !ev.Deadline.IsZero() {
				reason += " at " + ev.Deadline.UTC().Format(time.RFC3339)
			}
			// drainHosts writes its events last, then spot_interrupted: lock
			// no row after them here (event streams come last).
			hosts, err = s.drainHosts(ctx, tx, reason, causePreempt, "preempt", "id = $1", hostID)
			if err != nil || len(hosts) == 0 {
				return err
			}
			d := map[string]any{"host": hostID, "reason": truncate(ev.Reason, 100)}
			if !ev.Deadline.IsZero() {
				d["deadline"] = ev.Deadline.UTC()
			}
			return hostPoolEvent(ctx, tx, hostID, evSpotInterrupted, d)
		})
	})
	if err != nil {
		return err
	}
	s.log.Warn("host evicting", "host", hostID, "reason", ev.Reason, "deadline", ev.Deadline)
	s.notifyAll(hosts)
	s.Kick()
	return nil
}
