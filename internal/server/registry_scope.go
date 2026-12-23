package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
	"github.com/marcioapm/lux/internal/store"
)

// maxRegistryAsks bounds a runner connection's asks being answered; one
// over it is dropped, and the runner asks again.
const maxRegistryAsks = 64

type registryGrant struct {
	key              registryAccessKey
	access           spec.RegistryAccess
	serviceAccountID string
}

// answerRegistryAsk sends hostID its placement's registry scope, or
// nothing and one log line saying why.
func (s *Server) answerRegistryAsk(ctx context.Context, hostID string, f proto.Frame) {
	var ask proto.RegistryAsk
	_ = json.Unmarshal(f.Data, &ask)
	scope, err := s.registryScope(ctx, hostID, f.RunID, f.Epoch, ask.Reason == proto.AskRefused)
	if err == nil {
		// Live only: the frame has the token, which is never stored.
		err = s.hub.SendLive(hostID, proto.Frame{Type: proto.MsgRegistryScope, RunID: f.RunID, Epoch: f.Epoch, Data: proto.Marshal(scope)})
	}
	log := s.log.With("host", hostID, "run", truncate(f.RunID, 64), "epoch", f.Epoch, "reason", truncate(ask.Reason, 16))
	switch {
	case err == nil:
		log.Info("registry scope sent", "revision", scope.Revision, "expires", scope.ExpiresAt)
	case ctx.Err() == nil:
		log.Warn("registry scope not sent", "why", err)
	}
}

// registryScope is the scope of the placement registryGrant finds, if its
// integration's ceiling still covers the grant.
func (s *Server) registryScope(ctx context.Context, hostID, runID string, epoch int, refused bool) (proto.RegistryScope, error) {
	none := proto.RegistryScope{}
	g, err := s.registryGrant(ctx, hostID, runID, epoch)
	if err != nil {
		return none, err
	}
	in, policy, err := s.cfg.Registry.grantPolicy(g)
	if err != nil {
		return none, err
	}
	scope := proto.RegistryScope{Revision: g.key.revision, Host: s.cfg.Registry.IntegrationHost, RepoPrefix: in.RepoPrefix,
		Region: s.cfg.Registry.Region, Read: nonNil(g.access.Read), Push: nonNil(g.access.Push)}
	if g.access.Empty() {
		return scope, nil
	}
	if s.access == nil {
		return none, errors.New("no token source")
	}
	tok, err := s.access.token(ctx, g.key, refused, in.ContainerRoleARN, policy)
	if err != nil && tok.Password == "" {
		return none, fmt.Errorf("minting: %w", err)
	}
	if err != nil {
		s.log.Warn("registry token not renewed", "host", hostID, "run", runID, "epoch", epoch, "expires", tok.Expires, "why", err)
	}
	// The Run may have moved, ended or changed its grant during the mint.
	if now, err := s.registryGrant(ctx, hostID, runID, epoch); err != nil {
		return none, err
	} else if now.key != g.key {
		return none, errors.New("its grant changed during the mint")
	}
	scope.Token, scope.ExpiresAt = tok.Password, tok.Expires
	return scope, nil
}

// registryGrant is what keeps one host from another's token: the grant
// only of runID's current placement, at epoch, live and on hostID.
func (s *Server) registryGrant(ctx context.Context, hostID, runID string, epoch int) (registryGrant, error) {
	g := registryGrant{key: registryAccessKey{runID: runID, epoch: epoch}}
	err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT r.registry_access, r.registry_access_revision, r.registry_service_account_id
			FROM runs r JOIN placements p ON p.run_id = r.id AND p.epoch = r.current_epoch
			WHERE r.id = $1 AND r.current_epoch = $2 AND p.host_id = $3 AND p.state IN `+livePlacementStates+`
			  AND r.registry_access IS NOT NULL`, runID, epoch, hostID).Scan(&g.access, &g.key.revision, &g.serviceAccountID)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		err = errors.New("not this host's current placement of a Run with registry access")
	}
	return g, err
}

// grantPolicy is g's integration as configured now, if its ceiling still
// covers g, and the session policy (nil for empty lists).
func (c RegistryConfig) grantPolicy(g registryGrant) (RegistryIntegration, []byte, error) {
	for _, in := range c.Integrations {
		if in.ServiceAccountID != g.serviceAccountID {
			continue
		}
		if problems := g.access.OutsideCeiling("grant", in.Ceiling); len(problems) > 0 {
			return in, nil, fmt.Errorf("outside integration %s's ceiling: %s", in.Name, strings.Join(problems, "; "))
		}
		policy, err := CompileRegistryPolicy(RegistryPolicyTarget{Region: c.Region, RepoPrefix: in.RepoPrefix, ContainerRoleARN: in.ContainerRoleARN}, g.access)
		return in, policy, err
	}
	return RegistryIntegration{}, nil, fmt.Errorf("no integration for service account %s", g.serviceAccountID)
}
