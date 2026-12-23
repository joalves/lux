package shim

import (
	"strings"
	"testing"
	"time"
)

const (
	testRegistryHost   = "registry.example.com"
	testRegistryRegion = "eu-west-1"
	testRegistryPrefix = "org/base"
	testRegistryToken  = "tok3n+/value&with<odd>chars=="
	testBucketHost     = "example-layers.s3.eu-west-1.amazonaws.com"
)

var (
	testDigest    = "sha256:" + strings.Repeat("0a", 32)
	testDigest512 = "sha512:" + strings.Repeat("0a", 64)
)

func testRegistryScope() registryScope {
	return registryScope{
		revision: 1, host: testRegistryHost, repoPrefix: testRegistryPrefix, region: testRegistryRegion,
		read: []string{"stem/*", "team/app"}, push: []string{"team/app"},
		token: testRegistryToken, expiresAt: time.Now().Add(12 * time.Hour),
	}
}

// revokedRegistryScope takes all access away.
func revokedRegistryScope() registryScope {
	return registryScope{revision: 2, host: testRegistryHost, repoPrefix: testRegistryPrefix, region: testRegistryRegion}
}

func TestParseRegistryPath(t *testing.T) {
	for _, tc := range []struct {
		path string
		kind registryKind
		name string
		tail string
	}{
		{"/v2/team/app/manifests/v1.0_x", registryManifest, "team/app", "/manifests/v1.0_x"},
		{"/v2/team/app/manifests/" + testDigest, registryManifest, "team/app", "/manifests/" + testDigest},
		{"/v2/team/app/blobs/" + testDigest512, registryBlob, "team/app", "/blobs/" + testDigest512},
		{"/v2/team/app/blobs/uploads/", registryUploads, "team/app", "/blobs/uploads/"},
		{"/v2/team/app/blobs/uploads/a-b_c.d=", registryUpload, "team/app", "/blobs/uploads/a-b_c.d="},
		{"/v2/team/app/tags/list", registryTags, "team/app", "/tags/list"},
		{"/v2/team/app/referrers/" + testDigest, registryReferrers, "team/app", "/referrers/" + testDigest},
		{"/v2/app/manifests/" + strings.Repeat("t", 128), registryManifest, "app", "/manifests/" + strings.Repeat("t", 128)},
		// Repositories named like an endpoint.
		{"/v2/team/blobs/uploads/manifests/v1", registryManifest, "team/blobs/uploads", "/manifests/v1"},
		{"/v2/tags/list/tags/list", registryTags, "tags/list", "/tags/list"},
	} {
		rt, ok := parseRegistryPath(tc.path)
		if !ok || rt != (registryRoute{tc.kind, tc.name, tc.tail}) {
			t.Errorf("%s: %+v %v", tc.path, rt, ok)
		}
	}
}

// badRegistryPaths are refused with 404 whatever the method.
var badRegistryPaths = []string{
	"/", "/v2", "/v1/team/app/tags/list", "/v2/_catalog", "/v2/team/_catalog", "//v2/team/app/tags/list",
	"/v2//team/app/tags/list", "/v2/team//app/tags/list", "/v2/team/app//tags/list", "/v2/team/app/tags/list/",
	"/v2/tags/list", "/v2/team%2Fapp/tags/list", "/v2/team/app/manifests/v%31", "/v2/team/%61pp/tags/list",
	"/v2/team/../team/app/tags/list", "/v2/./team/app/tags/list", "/v2/team/app/manifests/..", "/v2/team/%2e%2e/app/tags/list",
	"/v2/Team/app/tags/list", "/v2/team/*/tags/list", "/v2/stem/*/manifests/v1", "/v2/team/app*/tags/list",
	"/v2/registry.example.com/app/tags/list",
	"/v2/team/app/manifests/", "/v2/team/app/manifests/.v1", "/v2/team/app/manifests/-v1", "/v2/team/app/manifests/" + strings.Repeat("t", 129),
	"/v2/team/app/manifests/sha256:abc", "/v2/team/app/manifests/sha256:" + strings.Repeat("0A", 32),
	"/v2/team/app/manifests/sha512:" + strings.Repeat("0a", 32), "/v2/team/app/manifests/md5:" + strings.Repeat("0a", 16),
	"/v2/team/app/blobs/v1", "/v2/team/app/blobs/sha256:" + strings.Repeat("0a", 33), "/v2/team/app/blobs/uploads",
	"/v2/team/app/blobs/uploads/a/b", "/v2/team/app/blobs/uploads/..", "/v2/team/app/blobs/uploads/.", "/v2/team/app/blobs/uploads/a~b",
	"/v2/team/app/referrers/v1", "/v2/team/app/tags", "/v2/team/app/tags/other", "/v2/team/app", "/v2/team/app/unknown/x",
	"/v2/" + strings.Repeat("a", 257) + "/tags/list",
}

func TestParseRegistryPathRefuses(t *testing.T) {
	for _, path := range badRegistryPaths {
		if rt, ok := parseRegistryPath(path); ok {
			t.Errorf("%s accepted as %+v", path, rt)
		}
	}
}

func TestRegistryScopeAllows(t *testing.T) {
	s := testRegistryScope()
	for _, tc := range []struct {
		name       string
		read, push bool
	}{
		{"stem/a", true, false}, {"stem/a/b", true, false}, {"stem", false, false}, {"stemx/a", false, false},
		{"team/app", true, true}, {"team/app/x", false, false}, {"team", false, false}, {"other", false, false},
	} {
		if r, p := s.allows(tc.name, registryRead), s.allows(tc.name, registryPush); r != tc.read || p != tc.push {
			t.Errorf("%s: read %v push %v", tc.name, r, p)
		}
	}
}

func TestRegistryRelocate(t *testing.T) {
	s := testRegistryScope()
	const up = "/v2/org/base/team/app/blobs/uploads/id1"
	const want = "/v2/team/app/blobs/uploads/id1"
	for loc, to := range map[string]string{
		up:                                      want,
		up + "?_state=a%2Fb+c%3d&x=;y&x=":       want + "?_state=a%2Fb+c%3d&x=;y&x=",
		up + "?":                                want + "?",
		"https://" + testRegistryHost + up:      want,
		"HTTPS://Registry.example.com:443" + up: want,
		"/v2/org/base/team/app/blobs/" + testDigest: "/v2/team/app/blobs/" + testDigest,
		"http://" + testRegistryHost + up:           "",
		"https://" + testRegistryHost + ":444" + up: "",
		"https://other.example.com" + up:            "",
		"https://u@" + testRegistryHost + up:        "",
		"https://" + testRegistryHost + "?x" + up:   "",
		"//" + testRegistryHost + up:                "",
		"/v2/team/app/blobs/uploads/id1":            "",
		"/v2/org/basement/team/app/blobs/uploads/i": "",
		"/v2/org/base/stem/a/blobs/uploads/id1":     "",
		"/v2/org/base/team/app/blobs/uploads/%2e":   "",
		"blobs/uploads/id1":                         "",
	} {
		if got, ok := s.relocate("team/app", loc); got != to || ok != (to != "") {
			t.Errorf("%s: %q %v, want %q", loc, got, ok, to)
		}
	}
	if got, ok := s.relink("team/app", `</v2/org/base/team/app/tags/list?last=b&n=2>; rel="next"`); !ok || got != `</v2/team/app/tags/list?last=b&n=2>; rel="next"` {
		t.Errorf("link %q %v", got, ok)
	}
	for _, link := range []string{"", "/v2/org/base/team/app/tags/list", `<https://other.example.com/v2/org/base/team/app/tags/list>; rel="next"`,
		`</v2/org/base/team/app/tags/list>; rel="next", <https://other.example.com/>; rel="x"`} {
		if got, ok := s.relink("team/app", link); ok {
			t.Errorf("link %q accepted as %q", link, got)
		}
	}
}

// badBlobTargets are redirects the proxy must not follow.
var badBlobTargets = []string{
	"https://storage.example.com/b", "http://" + testBucketHost + "/b", "https://example-layers.s3.us-east-1.amazonaws.com/b",
	"https://" + testBucketHost + ".example.com/b", "https://examples3.eu-west-1.amazonaws.com/b", "https://s3.eu-west-1.amazonaws.com/b",
	"https://.s3.eu-west-1.amazonaws.com/b", "https://" + testBucketHost + ":8443/b", "https://user@" + testBucketHost + "/b",
	"https://example-layers.s3.dualstack.us-east-1.amazonaws.com/b", "https://s3.dualstack.eu-west-1.amazonaws.com/b",
	"https://example-layers.s3.eu-west-1.amazonaws.com.cn/b", "https://a%5f.s3.eu-west-1.amazonaws.com/b", "//" + testBucketHost + "/b", "/b", "",
}

func TestRegistryBlobTarget(t *testing.T) {
	s := testRegistryScope()
	for _, loc := range []string{"https://" + testBucketHost + "/b?X-Sig=a%2Fb", "https://" + testBucketHost + ":443/b",
		"https://example-layers.s3.dualstack.eu-west-1.amazonaws.com/b", "https://a.b.s3.eu-west-1.amazonaws.com/b"} {
		if s.blobTarget(loc) == nil {
			t.Errorf("%s refused", loc)
		}
	}
	for _, loc := range badBlobTargets {
		if s.blobTarget(loc) != nil {
			t.Errorf("%s accepted", loc)
		}
	}
}

func TestRegistryMountQuery(t *testing.T) {
	for _, tc := range []struct{ raw, from, granted, denied string }{
		{"", "", "", ""},
		{"x=b&a=%2f", "", "x=b&a=%2f", "x=b&a=%2f"},
		{"mount=" + testDigest + "&from=stem/a", "stem/a", "from=org%2Fbase%2Fstem%2Fa&mount=" + strings.Replace(testDigest, ":", "%3A", 1), ""},
		{"mount=" + testDigest + "&from=stem/a&from=other", "", "", ""},
		{"mount=" + testDigest + "&from=stem/*&x=1", "", "x=1", "x=1"},
		{"mount=" + testDigest, "", "", ""},
		{"mount=latest&from=stem/a", "", "", ""},
		{"%6dount=" + testDigest + "&From=other", "", "", ""},
	} {
		for from, want := range map[string]string{tc.from: tc.granted, "": tc.denied} {
			m, err := parseRegistryMount(tc.raw)
			if err != nil || m.from != tc.from {
				t.Fatalf("%q: from %q, %v", tc.raw, m.from, err)
			}
			if tc.from == "" {
				want = tc.granted
			}
			if got := m.query(testRegistryPrefix, from); got != want {
				t.Errorf("%q from %q: %q, want %q", tc.raw, from, got, want)
			}
		}
	}
}

func TestRegistryScopePrepare(t *testing.T) {
	for what, change := range map[string]func(*registryScope){
		"host":                  func(s *registryScope) { s.host = "registry.example.com/x" },
		"region":                func(s *registryScope) { s.region = "" },
		"prefix":                func(s *registryScope) { s.repoPrefix = "org/*" },
		"token":                 func(s *registryScope) { s.token = "" },
		"token read only":       func(s *registryScope) { s.token, s.push = "", nil },
		"token push only":       func(s *registryScope) { s.token, s.read = "", nil },
		"host without access":   func(s *registryScope) { *s = revokedRegistryScope(); s.host = "" },
		"region without access": func(s *registryScope) { *s = revokedRegistryScope(); s.region = "" },
		"prefix without access": func(s *registryScope) { *s = revokedRegistryScope(); s.repoPrefix = "" },
		"read":                  func(s *registryScope) { s.read = []string{"Team"} },
		"push":                  func(s *registryScope) { s.push = []string{"Team"} },
	} {
		s := testRegistryScope()
		change(&s)
		field := strings.Fields(what)[0]
		if _, err := s.prepare(); err == nil || !strings.HasPrefix(err.Error(), "registry "+field) || strings.Contains(err.Error(), testRegistryToken) {
			t.Errorf("bad %s: %v", what, err)
		}
	}
	revoked := revokedRegistryScope()
	s, err := revoked.prepare()
	if err != nil {
		t.Fatal(err)
	}
	if len(s.red.pats) != 0 {
		t.Errorf("without a token, redacts %q", s.red.pats)
	}
}
