package proto

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"
)

const scopeToken = "live-token-value"

func testScope() RegistryScope {
	return RegistryScope{Revision: 3, Host: "registry.example", RepoPrefix: "example", Region: "eu-west-1",
		Read: []string{"team/*"}, Push: []string{"team/app"}, Token: scopeToken,
		ExpiresAt: time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)}
}

func TestRegistryScopeJSON(t *testing.T) {
	scope := testScope()
	in := ShimMsg{Type: ShimRegistry, Registry: &scope}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"type":"registry","registry":{"revision":3,"host":"registry.example","repoPrefix":"example","region":"eu-west-1",` +
		`"read":["team/*"],"push":["team/app"],"token":"live-token-value","expiresAt":"2030-01-02T03:04:05Z"}}`
	if string(b) != want {
		t.Fatalf("got  %s\nwant %s", b, want)
	}
	var out ShimMsg
	if err := json.Unmarshal(b, &out); err != nil || !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip: %v %s", err, b)
	}
}

func TestRegistryScopeRedacted(t *testing.T) {
	scope := testScope()
	msg := ShimMsg{Type: ShimRegistry, Registry: &scope}
	for name, v := range map[string]any{"value": scope, "pointer": &scope, "ShimMsg": msg, "*ShimMsg": &msg} {
		out := map[string]string{}
		for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
			out[verb] = fmt.Sprintf(verb, v)
		}
		var text, js bytes.Buffer
		slog.New(slog.NewTextHandler(&text, nil)).Info("m", "v", v)
		slog.New(slog.NewJSONHandler(&js, nil)).Info("m", "v", v)
		out["slog text"], out["slog JSON"] = text.String(), js.String()
		for how, s := range out {
			if strings.Contains(s, scopeToken) {
				t.Errorf("%s %s prints the token: %s", name, how, s)
			}
			if !strings.Contains(s, redactedToken) || !strings.Contains(s, "registry.example") {
				t.Errorf("%s %s: not the redacted scope: %s", name, how, s)
			}
		}
	}
	if scope.Token != scopeToken {
		t.Fatal("printing changed the scope")
	}
}
