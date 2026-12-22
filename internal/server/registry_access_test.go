package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/marcioapm/lux/internal/ids"
	"github.com/marcioapm/lux/internal/spec"
)

// registryAccessFixture: tenants t1 and t2; in t1 service accounts sa_gha
// (with an integration) and sa_other (without), a person's key; in t2 an
// account sa_t2 (without). Integrations are on unless off.
func registryAccessFixture(t *testing.T, on bool) (*Server, map[string]string) {
	t.Helper()
	s := testServer(t)
	ctx := context.Background()
	execSQL(t, s, ctx, `INSERT INTO tenants (id, name) VALUES ('t1', 't1'), ('t2', 't2')`)
	execSQL(t, s, ctx, `INSERT INTO users (id, email) VALUES ('usr_ada', 'ada@example.com')`)
	execSQL(t, s, ctx, `INSERT INTO memberships (tenant_id, user_id, role) VALUES ('t1', 'usr_ada', 'admin')`)
	execSQL(t, s, ctx, `INSERT INTO service_accounts (id, tenant_id, name, role) VALUES
		('sa_gha', 't1', 'gha', 'member'), ('sa_other', 't1', 'other', 'member'), ('sa_t2', 't2', 'gha', 'member')`)
	keys := map[string]string{}
	for _, k := range []struct{ id, tenant, sa, user string }{
		{"k_gha", "t1", "sa_gha", ""}, {"k_other", "t1", "sa_other", ""}, {"k_t2", "t2", "sa_t2", ""}, {"k_ada", "t1", "", "usr_ada"},
	} {
		keys[k.id] = ids.Secret("luxk")
		execSQL(t, s, ctx, `INSERT INTO api_keys (id, tenant_id, name, key_hash, scopes, service_account_id, user_id)
			VALUES ($1, $2, $1, $3, ARRAY['run'], nullif($4, ''), nullif($5, ''))`, k.id, k.tenant, ids.Hash(keys[k.id]), k.sa, k.user)
	}
	if on {
		s.cfg.Registry.Region = "eu-west-1"
		s.cfg.Registry.Integrations = []RegistryIntegration{{Name: "lux-gha", ServiceAccountID: "sa_gha", RepoPrefix: "lux-gha/acme",
			ContainerRoleARN: "arn:aws:iam::123456789012:role/lux-registry-container",
			Ceiling:          spec.RegistryAccess{Read: []string{"base/*", "widgets/*"}, Push: []string{"widgets/cache/*"}}}}
	}
	return s, keys
}

func registryRun(access string) []byte {
	return []byte(`{"image": {"ref": "alpine"}, "workload": {"adapter": "generic", "command": ["true"]}, "registry": {"access": ` + access + `}}`)
}

func TestRegistryAccessSubmit(t *testing.T) {
	s, keys := registryAccessFixture(t, true)
	code, out := postJSON(t, s, keys["k_gha"], "/v1/runs", registryRun(
		`{"read": ["widgets/cache/b", "base/*", "widgets/cache/*", "base/*"], "push": ["widgets/cache/b"]}`))
	if code != http.StatusCreated {
		t.Fatalf("submit: %d %v", code, out)
	}
	id := out["id"].(string)
	want := RunRegistry{Read: []string{"base/*", "widgets/cache/*"}, Push: []string{"widgets/cache/b"}, Revision: 0, ServiceAccountID: "sa_gha"}
	var run Run
	if code := getJSON(t, s, keys["k_gha"], "/v1/runs/"+id, &run); code != 200 || run.Registry == nil || !reflect.DeepEqual(*run.Registry, want) {
		t.Fatalf("Run JSON: %d %+v", code, run.Registry)
	}
	if run.Spec.Registry != nil {
		t.Fatalf("the grant is in the spec runners get: %+v", run.Spec.Registry)
	}
	if got := queryOne[string](t, s, `SELECT registry_tenant_id || '/' || registry_service_account_id FROM runs WHERE id = $1`, id); got != "t1/sa_gha" {
		t.Fatalf("principal %q", got)
	}
	if got := queryOne[bool](t, s, `SELECT spec ? 'registry' FROM runs WHERE id = $1`, id); got {
		t.Fatal("stored spec carries registry")
	}
	// The person in the tenant reads it too, and GET /v1/runs shows it.
	const wantJSON = `{"push":["widgets/cache/b"],"read":["base/*","widgets/cache/*"],"revision":0,"serviceAccountId":"sa_gha"}`
	var raw map[string]any
	if code := getJSON(t, s, keys["k_ada"], "/v1/runs/"+id, &raw); code != 200 {
		t.Fatalf("person read: %d", code)
	}
	b, _ := json.Marshal(raw["registryAccess"])
	if string(b) != wantJSON {
		t.Fatalf("registryAccess JSON %s", b)
	}
	var list struct{ Runs []map[string]any }
	if code := getJSON(t, s, keys["k_ada"], "/v1/runs", &list); code != 200 || len(list.Runs) != 1 {
		t.Fatalf("list: %d %d Runs", code, len(list.Runs))
	}
	if b, _ := json.Marshal(list.Runs[0]["registryAccess"]); string(b) != wantJSON {
		t.Fatalf("list registryAccess JSON %s", b)
	}

	// Opted in with nothing: valid, recorded as empty lists.
	code, out = postJSON(t, s, keys["k_gha"], "/v1/runs", registryRun(`{"read": [], "push": []}`))
	if code != http.StatusCreated {
		t.Fatalf("empty access: %d %v", code, out)
	}
	run = Run{}
	if getJSON(t, s, keys["k_gha"], "/v1/runs/"+out["id"].(string), &run); run.Registry == nil || len(run.Registry.Read) != 0 || run.Registry.Read == nil {
		t.Fatalf("empty access: %+v", run.Registry)
	}

	// A legacy Run, even from the integration's account: no grant.
	code, out = postJSON(t, s, keys["k_gha"], "/v1/runs", minimalRun)
	if code != http.StatusCreated {
		t.Fatalf("legacy: %d %v", code, out)
	}
	var legacy map[string]any
	getJSON(t, s, keys["k_gha"], "/v1/runs/"+out["id"].(string), &legacy)
	if _, ok := legacy["registryAccess"]; ok {
		t.Fatalf("legacy Run shows registryAccess: %v", legacy["registryAccess"])
	}
	if n := queryOne[int](t, s, `SELECT count(*) FROM runs WHERE id = $1 AND registry_access IS NULL AND registry_service_account_id IS NULL`, out["id"]); n != 1 {
		t.Fatal("legacy Run recorded a grant")
	}
}

func TestRegistryAccessRefused(t *testing.T) {
	s, keys := registryAccessFixture(t, true)
	keys["k_op"] = operatorKey(t, s, context.Background())
	ok := `{"read": ["widgets/app"], "push": []}`
	for name, c := range map[string]struct {
		key, access string
		status      int
		code, names string
	}{
		"other account":           {"k_other", ok, 403, "registry_access_denied", "has none"},
		"same name, other tenant": {"k_t2", ok, 403, "registry_access_denied", "has none"},
		"person's key":            {"k_ada", ok, 403, "registry_access_denied", "has none"},
		// Pins the outcome only: an operator key has no service account, so
		// that check refuses it before the p.Operator clause is reached.
		"operator key": {"k_op", ok, 403, "registry_access_denied", "has none"},
		// Sent at read[1], canonical read[0]: quoted by entry, not index.
		"outside read":       {"k_gha", `{"read": ["widgets/app", "secret/app"], "push": []}`, 403, "registry_access_denied", `registry.access.read "secret/app": outside the integration's read ceiling`},
		"x/* is not xy/":     {"k_gha", `{"read": ["widgetsx/app"], "push": []}`, 403, "registry_access_denied", "widgetsx/app"},
		"wider than ceiling": {"k_gha", `{"read": ["widgets/*", "base"], "push": []}`, 403, "registry_access_denied", `"base"`},
		"outside push":       {"k_gha", `{"read": ["widgets/*"], "push": ["widgets/app"]}`, 403, "registry_access_denied", `registry.access.push "widgets/app": outside the integration's push ceiling`},
		"push * vs exact":    {"k_gha", `{"read": ["widgets/*"], "push": ["widgets/cache/*", "widgets/cache"]}`, 403, "registry_access_denied", `"widgets/cache"`},
		"push not in read":   {"k_gha", `{"read": ["base/*"], "push": ["widgets/cache/b"]}`, 422, "invalid_spec", "not within registry.access.read"},
		"malformed":          {"k_gha", `{"read": ["Widgets/app"], "push": []}`, 422, "invalid_spec", `registry.access.read[0] "Widgets/app"`},
		"host":               {"k_gha", `{"read": ["123456789012.dkr.ecr.eu-west-1.amazonaws.com/widgets/app"], "push": []}`, 422, "invalid_spec", "registry.access.read[0]"},
		"tag":                {"k_gha", `{"read": ["widgets/app:latest"], "push": []}`, 422, "invalid_spec", "registry.access.read[0]"},
		"unknown field":      {"k_gha", `{"read": [], "push": [], "pull": []}`, 400, "bad_request", "pull"},
		"null access":        {"k_gha", `null`, 422, "invalid_spec", "registry.access is required"},
		// Within the ceiling and 248 bytes, but lux-gha/acme/<it> is 261.
		"full name too long": {"k_gha", `{"read": ["widgets/` + strings.Repeat("a", 240) + `"], "push": []}`, 422, "invalid_spec", "longer than ECR's"},
	} {
		path := "/v1/runs"
		if c.key == "k_op" {
			path += "?tenant=t1"
		}
		code, out := postJSON(t, s, keys[c.key], path, registryRun(c.access))
		gotCode, msg := errCode(out)
		if code != c.status || gotCode != c.code || !strings.Contains(msg, c.names) {
			t.Errorf("%s: %d %s %q", name, code, gotCode, msg)
		}
		// Checks after canonicalisation name no index: it would not be the sent one.
		if c.code == "registry_access_denied" && strings.Contains(msg, "[") {
			t.Errorf("%s: %q quotes a list index", name, msg)
		}
	}
	if n := queryOne[int](t, s, `SELECT count(*) FROM runs`); n != 0 {
		t.Fatalf("%d Runs created by refused submits", n)
	}
	// details lists each entry outside the ceiling, one per problem.
	code, out := postJSON(t, s, keys["k_gha"], "/v1/runs", registryRun(`{"read": ["widgets/app", "secret/app", "other/*"], "push": []}`))
	details, _ := out["error"].(map[string]any)["details"].([]any)
	wantDetails := []any{`registry.access.read "other/*": outside the integration's read ceiling`, `registry.access.read "secret/app": outside the integration's read ceiling`}
	if code != 403 || !reflect.DeepEqual(details, wantDetails) {
		t.Fatalf("details: %d %#v", code, out)
	}
	// Over the policy limit: refused whole, typed.
	var read []string
	for i := range 12 {
		read = append(read, "widgets/"+strings.Repeat(string(rune('a'+i)), 120))
	}
	b, _ := json.Marshal(map[string]any{"read": read, "push": []string{}})
	code, out = postJSON(t, s, keys["k_gha"], "/v1/runs", registryRun(string(b)))
	if gotCode, msg := errCode(out); code != 422 || gotCode != "registry_policy_too_large" {
		t.Fatalf("too large: %d %s %q", code, gotCode, msg)
	}
	// validateOnly refuses as submit does.
	code, out = postJSON(t, s, keys["k_other"], "/v1/runs?validateOnly=true", registryRun(ok))
	if gotCode, _ := errCode(out); code != 403 || gotCode != "registry_access_denied" {
		t.Fatalf("validateOnly: %d %s", code, gotCode)
	}
}

// Without [registry.integrations] the field is refused, never ignored;
// Runs without it are untouched.
func TestRegistryAccessUnconfigured(t *testing.T) {
	s, keys := registryAccessFixture(t, false)
	code, out := postJSON(t, s, keys["k_gha"], "/v1/runs", registryRun(`{"read": [], "push": []}`))
	if gotCode, msg := errCode(out); code != 403 || gotCode != "registry_access_denied" || !strings.Contains(msg, "no registry integrations") {
		t.Fatalf("unconfigured: %d %s %q", code, gotCode, msg)
	}
	if code, out := postJSON(t, s, keys["k_gha"], "/v1/runs", minimalRun); code != http.StatusCreated {
		t.Fatalf("legacy: %d %v", code, out)
	}
}

// A replay with the same Idempotency-Key must carry the same grant.
func TestRegistryAccessReplay(t *testing.T) {
	s, keys := registryAccessFixture(t, true)
	post := func(body []byte) (int, map[string]any) {
		t.Helper()
		return postJSONHeader(t, s, keys["k_gha"], "/v1/runs", body, "Idempotency-Key", "job-1")
	}
	code, first := post(registryRun(`{"read": ["base/*"], "push": []}`))
	if code != http.StatusCreated {
		t.Fatalf("first: %d %v", code, first)
	}
	if code, again := post(registryRun(`{"read": ["base/*", "base/x"], "push": []}`)); code != 200 || again["id"] != first["id"] {
		t.Fatalf("same canonical grant: %d %v", code, again)
	}
	for _, body := range [][]byte{registryRun(`{"read": ["widgets/*"], "push": []}`), minimalRun} {
		if code, out := post(body); code != http.StatusConflict {
			t.Fatalf("other grant: %d %v", code, out)
		}
	}
}

func postJSONHeader(t *testing.T, s *Server, key, path string, body []byte, header, value string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(header, value)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, req)
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

// The stored spec has no registry.access, so every way to change a live
// Run's servers must consult the recorded grant.
func TestRegistryProxyPortLiveServers(t *testing.T) {
	s, keys := registryAccessFixture(t, true)
	key := keys["k_gha"]
	for name, c := range map[string]struct {
		body    []byte
		refused bool
	}{
		"set":         {registryRun(`{"read": ["widgets/app"], "push": []}`), true},
		"empty lists": {registryRun(`{"read": [], "push": []}`), true},
		"absent":      {minimalRun, false},
	} {
		t.Run(name, func(t *testing.T) {
			code, out := postJSON(t, s, key, "/v1/runs", c.body)
			if code != http.StatusCreated {
				t.Fatalf("submit: %d %v", code, out)
			}
			run := out["id"].(string)
			create := func(path string, body map[string]any) string {
				t.Helper()
				w := apiCall(t, s, key, http.MethodPost, path, body)
				var sv struct{ ID string }
				if err := json.Unmarshal(w.Body.Bytes(), &sv); err != nil || w.Code != http.StatusCreated {
					t.Fatalf("POST %s: %d %s", path, w.Code, w.Body)
				}
				return sv.ID
			}
			create("/v1/runs/"+run+"/servers", map[string]any{"name": "put", "port": 3000})
			patch := create("/v1/runs/"+run+"/servers", map[string]any{"name": "patch", "port": 3001})
			free := create("/v1/servers", map[string]any{"name": "free", "port": spec.RegistryProxyPort, "lifetime": "owner"})
			for _, r := range []struct {
				method, path string
				body         map[string]any
			}{
				{http.MethodPost, "/v1/runs/" + run + "/servers", map[string]any{"name": "add", "port": spec.RegistryProxyPort}},
				{http.MethodPut, "/v1/runs/" + run + "/servers/put", map[string]any{"port": spec.RegistryProxyPort}},
				{http.MethodPatch, "/v1/servers/" + patch, map[string]any{"port": spec.RegistryProxyPort}},
				{http.MethodPost, "/v1/servers", map[string]any{"name": "new", "port": spec.RegistryProxyPort, "runId": run, "lifetime": "owner"}},
				{http.MethodPost, "/v1/servers/" + free + "/attach", map[string]any{"runId": run}},
			} {
				w := apiCall(t, s, key, r.method, r.path, r.body)
				if refused := w.Code == http.StatusUnprocessableEntity && strings.Contains(w.Body.String(), "registry proxy's port"); refused != c.refused || (!refused && w.Code >= 300) {
					t.Errorf("%s %s: %d %s", r.method, r.path, w.Code, w.Body)
				}
			}
		})
	}
}
