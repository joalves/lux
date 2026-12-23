package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ecrtypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5"

	"github.com/marcioapm/lux/internal/ids"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
	"github.com/marcioapm/lux/internal/store"
)

// A Run with a grant fits only a host whose runner has the registry proxy,
// a chosen one too; one without is untouched.
func TestHostFitRegistryProxy(t *testing.T) {
	plain, old := fitFixture()
	_, capable := fitFixture()
	capable.Caps = []string{proto.CapRegistryProxy}
	granted := plain
	granted.Registry = true
	chosen := granted
	chosen.PlaceOn = old.ID
	for _, r := range []pendingRun{granted, chosen} {
		if b := hostFit(r, old); len(b) != 1 || b[0].Kind != kindRegistryProxy {
			t.Errorf("an old runner: blockers %+v", b)
		}
		if b := hostFit(r, capable); len(b) != 0 {
			t.Errorf("a capable runner: blockers %+v", b)
		}
	}
	if b := hostFit(plain, old); len(b) != 0 {
		t.Errorf("no grant: blockers %+v", b)
	}
	if adm := normalAdmission(granted, []*candidateHost{old}); adm.Host != nil || len(adm.Blockers) != 1 || adm.Blockers[0].Code != blockCapability {
		t.Errorf("admission %+v, want a capability blocker", adm)
	}
	spot := granted
	spot.Spec.Spot = true
	old.Caps = []string{proto.CapSpotReclaim}
	if adm := spotAdmission(spot, []*candidateHost{old}, nil, time.Now()); adm.Host != nil || adm.Blockers[0].Code != blockCapability {
		t.Errorf("spot admission %+v, want a capability blocker", adm)
	}
}

// A Run with a grant from its submit to its scope: it waits for a host
// with the registry proxy, its assignment names the registry and nothing
// more, an assignment not yet taken goes back when its host loses the
// capability, and the token luxd then sends over the WebSocket is in no
// table, log line or API answer.
func TestRegistryGrantCycle(t *testing.T) {
	const token = "recognisable-registry-token"
	basic := base64.StdEncoding.EncodeToString([]byte("AWS:" + token))
	s, keys := registryAccessFixture(t, true)
	ctx, key := context.Background(), keys["k_gha"]
	logs := &syncBuffer{}
	s.log = slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	s.cfg.Registry.IntegrationHost = testRegistryHost
	ecr := &fakeECR{now: time.Now, token: func() (*ecrtypes.AuthorizationData, error) {
		return &ecrtypes.AuthorizationData{AuthorizationToken: &basic, ExpiresAt: aws.Time(time.Now().Add(12 * time.Hour))}, nil
	}}
	s.access = newRegistryAccessMinter(&ECRAccessSource{api: ecr}, time.Now)
	t.Cleanup(s.access.close)
	namedPools(t, s, "default")
	execSQL(t, s, ctx, `UPDATE pools SET shared = true WHERE id = 'default'`)
	readyHost(t, s, "h1", "default", "", false)

	submit := func(body []byte) string {
		t.Helper()
		var sp map[string]any
		_ = json.Unmarshal(body, &sp)
		sp["placement"] = map[string]any{"pool": "default"}
		b, _ := json.Marshal(sp)
		code, out := postJSON(t, s, key, "/v1/runs", b)
		if code != http.StatusCreated {
			t.Fatalf("submit: %d %v", code, out)
		}
		schedule(t, s)
		return out["id"].(string)
	}
	state := func(run string) (state, reason string) {
		systemScan(t, s, `SELECT state, state_reason FROM runs WHERE id = $1`, []any{run}, &state, &reason)
		return state, reason
	}
	access := registryRun(`{"read": ["widgets/app"], "push": []}`)
	code, answer := postJSON(t, s, key, "/v1/runs?validateOnly=true", []byte(strings.Replace(string(access), `{"image"`, `{"placement":{"pool":"default"},"image"`, 1)))
	if code != 200 || answer["wouldStartNow"] == true {
		t.Fatalf("validateOnly: %d %v", code, answer)
	}
	run := submit(access)
	const want = "waiting for capacity: 1 host in its pool runs a lux-runner without the registry proxy (the Run has registry.access)"
	if st, why := state(run); st == StateScheduled || why != want {
		t.Fatalf("on an old runner: %s %q", st, why)
	}
	if st, _ := state(submit(minimalRun)); st != StateScheduled {
		t.Fatalf("a Run without a grant on an old runner: %s", st)
	}

	// Placed on a capable host that comes back without the capability
	// before it took the assignment: refused there, and queued again.
	capable := []string{proto.CapRegistryProxy}
	execSQL(t, s, ctx, `UPDATE hosts SET capabilities = $1`, capable)
	schedule(t, s)
	if st, why := state(run); st != StateScheduled {
		t.Fatalf("with a capable runner: %s %q", st, why)
	}
	execSQL(t, s, ctx, `UPDATE hosts SET capabilities = '{}'`)
	msgs, err := s.pendingMessages(ctx, "h1", false)
	if err != nil || slices.ContainsFunc(msgs, func(f proto.Frame) bool { return f.RunID == run }) {
		t.Fatalf("delivered to a runner without the capability (%v)", err)
	}
	if st, _ := state(run); st == StateScheduled {
		t.Fatal("still placed on a runner without the capability")
	}
	if why := queryOne[string](t, s, `SELECT exit_reason FROM placements WHERE run_id = $1`, run); why != registryProxyGone {
		t.Fatalf("its placement ended for %q", why)
	}

	// An operator cannot choose such a host for it either.
	host := "h1"
	if err := s.db.Tx(ctx, store.System(), func(tx pgx.Tx) error {
		return checkChosenHost(ctx, tx, run, &spec.RunSpec{}, &host)
	}); err == nil || !strings.Contains(err.Error(), "lacks the registry proxy") {
		t.Fatalf("chosen host: %v", err)
	}

	raw := ids.Secret("luxh")
	execSQL(t, s, ctx, `INSERT INTO host_tokens (id, pool_id, token_hash) VALUES ('tok1', 'default', $1)`, ids.Hash(raw))
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	wctx, cancel := context.WithTimeout(ctx, 60*time.Second) // a watchdog
	defer cancel()
	ws, _, err := websocket.Dial(wctx, srv.URL+"/runner/v1/ws", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer " + raw}}})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	send := func(f proto.Frame) {
		t.Helper()
		if err := writeFrame(wctx, ws, f); err != nil {
			t.Fatal(err)
		}
	}
	await := func(typ, run string) proto.Frame {
		t.Helper()
		for {
			var f proto.Frame
			if err := readFrame(wctx, ws, &f); err != nil {
				t.Fatalf("no %s: %v", typ, err)
			}
			if f.Type == typ && f.RunID == run {
				return f
			}
		}
	}
	send(proto.Frame{Type: proto.MsgHello, Data: proto.Marshal(proto.Hello{Name: "h1", ProtocolVersion: proto.Version, Capabilities: capable, Capacity: proto.Capacity{Runs: 10}})})
	await(proto.MsgWelcome, "")
	schedule(t, s)
	f := await(proto.MsgAssign, run)
	var a proto.Assign
	if err := json.Unmarshal(f.Data, &a); err != nil || a.Registry == nil || *a.Registry != (proto.AssignRegistry{Host: testRegistryHost, Region: "eu-west-1"}) {
		t.Fatalf("assignment's registry %+v (%v)", a.Registry, err)
	}
	if strings.Contains(string(f.Data), "widgets/app") {
		t.Fatalf("the assignment has the grant's lists: %s", f.Data)
	}
	if n := queryOne[int](t, s, `SELECT count(*) FROM host_messages WHERE type = 'assign' AND run_id <> $1 AND payload ? 'registry'`, run); n != 0 {
		t.Fatal("an assignment without a grant names the registry")
	}
	send(proto.Frame{Type: proto.MsgAck, ID: f.ID})
	for _, why := range []string{proto.AskStart, proto.AskRefused} {
		send(proto.Frame{Type: proto.MsgRegistryAsk, RunID: run, Epoch: f.Epoch, Data: proto.Marshal(proto.RegistryAsk{Reason: why})})
		var sc proto.RegistryScope
		if got := await(proto.MsgRegistryScope, run); json.Unmarshal(got.Data, &sc) != nil || sc.Token != token || !slices.Equal(sc.Read, []string{"widgets/app"}) {
			t.Fatalf("%s: scope %v", why, sc)
		}
	}
	// A mint that fails is logged, without a token.
	ecr.token = func() (*ecrtypes.AuthorizationData, error) {
		return &ecrtypes.AuthorizationData{AuthorizationToken: aws.String(basic[1:]), ExpiresAt: aws.Time(time.Now())}, nil
	}
	s.answerRegistryAsk(ctx, "h1", proto.Frame{RunID: run, Epoch: f.Epoch})
	execSQL(t, s, ctx, `UPDATE runs SET registry_access_revision = 1 WHERE id = $1`, run)
	s.answerRegistryAsk(ctx, "h1", proto.Frame{RunID: run, Epoch: f.Epoch})
	if !strings.Contains(logs.String(), "token is not") {
		t.Fatalf("the failed mint was not logged:\n%s", logs)
	}

	for _, secret := range []string{token, basic, basic[1:30]} {
		notStored(t, s, ctx, logs, secret)
		for _, path := range []string{"/v1/runs", "/v1/runs/" + run, "/v1/runs/" + run + "/events"} {
			w := apiCall(t, s, key, http.MethodGet, path, nil)
			if w.Code != http.StatusOK || strings.Contains(w.Body.String(), secret) {
				t.Errorf("GET %s: %d, or it has the token", path, w.Code)
			}
		}
	}
	if len(ecr.assumed) != 3 || aws.ToString(ecr.assumed[0].Policy) == "" || !strings.Contains(aws.ToString(ecr.assumed[0].Policy), "lux-gha/acme/widgets/app") {
		t.Fatalf("%d AssumeRole calls", len(ecr.assumed))
	}
}
