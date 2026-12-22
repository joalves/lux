package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

func grantRegistry(t *testing.T, s *Server, runID string) {
	t.Helper()
	execSQL(t, s, context.Background(), `UPDATE runs SET registry_access = '{"read":["a"],"push":[]}', registry_tenant_id = tenant_id,
		registry_service_account_id = 'sa' WHERE id = $1`, runID)
}

// luxd answers an ask only for the Run's current placement, live, on the
// asking host, with a grant its integration still covers; every other ask
// gets no frame, no mint and one log line without the token.
func TestRegistryAskAnswered(t *testing.T) {
	s, _ := registryAccessFixture(t, true)
	ctx := context.Background()
	logs := &syncBuffer{}
	s.log = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	src := &fakeAccessSource{ttl: 12 * time.Hour}
	s.access = newRegistryAccessMinter(src, time.Now)
	t.Cleanup(s.access.close)
	s.cfg.Registry.IntegrationHost = testRegistryHost

	execSQL(t, s, ctx, `INSERT INTO hosts (id, name, state) VALUES ('h1', 'h1', 'ready'), ('h2', 'h2', 'ready')`)
	execSQL(t, s, ctx, `INSERT INTO runs (id, tenant_id, spec, state, current_epoch, registry_access, registry_tenant_id, registry_service_account_id)
		SELECT id, 't1', '{}', 'running', 2, a::jsonb, CASE WHEN a IS NOT NULL THEN 't1' END, CASE WHEN a IS NOT NULL THEN sa END FROM (VALUES
			('granted', '{"read":["base/*"],"push":[]}', 'sa_gha'), ('empty', '{"read":[],"push":[]}', 'sa_gha'),
			('ended', '{"read":["base/*"],"push":[]}', 'sa_gha'), ('plain', NULL, NULL),
			('gone', '{"read":["base/*"],"push":[]}', 'sa_removed'), ('wide', '{"read":["base/*","secret/app"],"push":[]}', 'sa_gha')) v(id, a, sa)`)
	// Every Run was on h2 first and is on h1 now; both hold a live row, as
	// while an old placement's host has yet to report its end.
	execSQL(t, s, ctx, `INSERT INTO placements (id, tenant_id, run_id, host_id, epoch, state)
		SELECT id || '-1', 't1', id, 'h2', 1, 'running' FROM runs
		UNION ALL SELECT id || '-2', 't1', id, 'h1', 2, CASE WHEN id = 'ended' THEN 'exited' ELSE 'running' END FROM runs`)
	conns := map[string]*runnerConn{}
	for _, h := range []string{"h1", "h2"} {
		conns[h] = &runnerConn{hostID: h, send: make(chan proto.Frame, 4), notify: make(chan struct{}, 1), done: make(chan struct{})}
		s.hub.conns[h] = conns[h]
	}
	ask := func(host, run string, epoch int, reason string) *proto.RegistryScope {
		t.Helper()
		before := strings.Count(logs.String(), "\n")
		s.answerRegistryAsk(ctx, host, proto.Frame{Type: proto.MsgRegistryAsk, RunID: run, Epoch: epoch, Data: proto.Marshal(proto.RegistryAsk{Reason: reason})})
		if n := strings.Count(logs.String(), "\n") - before; n != 1 {
			t.Errorf("%s for %s/%d: %d log lines, want 1", host, run, epoch, n)
		}
		for _, h := range []string{"h1", "h2"} {
			select {
			case f := <-conns[h].send:
				var sc proto.RegistryScope
				if h != host || f.Type != proto.MsgRegistryScope || f.RunID != run || f.Epoch != epoch || json.Unmarshal(f.Data, &sc) != nil {
					t.Fatalf("%s got a %s for %s/%d", h, f.Type, f.RunID, f.Epoch)
				}
				return &sc
			default:
			}
		}
		return nil
	}

	first := ask("h1", "granted", 2, proto.AskStart)
	if first == nil || first.Token != "access-token-pw-1" || first.Host != testRegistryHost || first.RepoPrefix != "lux-gha/acme" ||
		first.Region != "eu-west-1" || first.Revision != 0 || !slices.Equal(first.Read, []string{"base/*"}) || first.Push == nil ||
		time.Until(first.ExpiresAt) < 11*time.Hour {
		t.Fatalf("scope %+v", first)
	}
	if !strings.Contains(src.policies[0], "repository/lux-gha/acme/base/*") || src.roles[0] != testContainerRole {
		t.Fatalf("minted as %s under %q", src.roles[0], src.policies[0])
	}
	for name, c := range map[string]struct {
		host, run string
		epoch     int
	}{
		"another host":              {"h2", "granted", 2},
		"another host, its epoch":   {"h2", "granted", 1},
		"an old epoch":              {"h1", "granted", 1},
		"a future epoch":            {"h1", "granted", 3},
		"an ended placement":        {"h1", "ended", 2},
		"a Run without a grant":     {"h1", "plain", 2},
		"an integration removed":    {"h1", "gone", 2},
		"outside today's ceiling":   {"h1", "wide", 2},
		"an unknown Run":            {"h1", "nope", 2},
		"no epoch (never current)":  {"h1", "granted", 0},
		"another host, empty grant": {"h2", "empty", 2},
	} {
		if sc := ask(c.host, c.run, c.epoch, proto.AskStart); sc != nil {
			t.Errorf("%s was answered: %v", name, sc)
		}
	}
	if sc := ask("h1", "empty", 2, proto.AskStart); sc == nil || sc.Token != "" || sc.Read == nil || !sc.ExpiresAt.IsZero() {
		t.Fatalf("empty grant: %v", sc)
	}
	if src.mints() != 1 {
		t.Fatalf("%d mints, want the granted Run's only", src.mints())
	}
	if sc := ask("h1", "granted", 2, proto.AskAdopt); sc == nil || sc.Token != first.Token {
		t.Fatal("not the cached token")
	}
	// With 50 minutes left and a source that fails, still that one.
	left := 50 * time.Minute
	s.access.now = func() time.Time { return first.ExpiresAt.Add(-left) }
	src.fail = errors.New("AccessDenied")
	s.answerRegistryAsk(ctx, "h1", proto.Frame{RunID: "granted", Epoch: 2, Data: proto.Marshal(proto.RegistryAsk{Reason: proto.AskAdopt})})
	var held proto.RegistryScope
	select {
	case f := <-conns["h1"].send:
		_ = json.Unmarshal(f.Data, &held)
	default:
	}
	if held.Token != first.Token || !strings.Contains(logs.String(), "registry token not renewed") {
		t.Fatalf("a failed mint answered %v:\n%s", held, logs)
	}
	left, src.fail = left-registryRetry, nil
	if sc := ask("h1", "granted", 2, proto.AskRefused); sc == nil || sc.Token == first.Token {
		t.Fatal("no new token for a refused one")
	}

	// A new revision is another token under the new lists' policy.
	execSQL(t, s, ctx, `UPDATE runs SET registry_access = '{"read":["widgets/*"],"push":[]}', registry_access_revision = 1 WHERE id = 'granted'`)
	last := time.Now() // no storage reapers
	if s.reapOnce(ctx, &last); len(s.access.held()) != 0 {
		t.Fatal("kept a superseded revision's token")
	}
	if sc := ask("h1", "granted", 2, proto.AskRenew); sc == nil || sc.Revision != 1 || sc.Token != "access-token-pw-4" || !strings.Contains(src.policies[3], "acme/widgets/*") {
		t.Fatalf("revision 1: %v", sc)
	}
	// One whose grant changes while its token is minted gets no answer, nor
	// does one that ends.
	src.during = func() { execSQL(t, s, ctx, `UPDATE runs SET registry_access_revision = 3 WHERE id = 'granted'`) }
	execSQL(t, s, ctx, `UPDATE runs SET registry_access_revision = 2 WHERE id = 'granted'`)
	if sc := ask("h1", "granted", 2, proto.AskRenew); sc != nil || src.mints() != 5 {
		t.Fatalf("revised during its mint: %v", sc)
	}
	src.during = func() { execSQL(t, s, ctx, `UPDATE placements SET state = 'exited' WHERE id = 'granted-2'`) }
	if sc := ask("h1", "granted", 2, proto.AskRenew); sc != nil || src.mints() != 6 {
		t.Fatalf("ended during its mint: %v", sc)
	}
	if err := s.dropRegistryTokens(ctx); err != nil || len(s.access.held()) != 0 {
		t.Fatalf("kept an ended placement's token: %v", err)
	}
	if strings.Contains(logs.String(), "access-token-pw") {
		t.Fatalf("a token in the log:\n%s", logs)
	}
}
