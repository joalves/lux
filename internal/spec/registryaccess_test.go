package spec

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestRegistryPathGrammar(t *testing.T) {
	valid := []string{
		"a", "app", "team/app", "team/app/sub", "x/a.b", "a_b", "a-b", "a1/b2-c3.d4_e5",
		"team/*", "team/app/*", "x/y/z/*", "0/9",
		strings.Repeat("a", MaxRegistryRepoName),
	}
	for _, v := range valid {
		if p := RegistryPathProblem(v); p != "" {
			t.Errorf("%q: refused (%s)", v, p)
		}
	}
	invalid := map[string][]string{
		"empty":                {"", "/*", "*"},
		"leading slash":        {"/a", "/a/b", "/a/*"},
		"trailing slash":       {"a/", "a/b/", "a//*"},
		"empty segment":        {"a//b", "a///b"},
		"dot segments":         {".", "..", "a/./b", "a/../b", "../a", "a/.."},
		"whitespace":           {" a", "a ", "a b", "a\tb", "a\n", "\u00a0a"},
		"percent":              {"a%2fb", "%41"},
		"colon / tag":          {"a:latest", "team/app:v1", "a:"},
		"backslash":            {`a\b`, `a\*`},
		"braces":               {"a{b}", "{a}", "a/{x}/*"},
		"dollar / IAM var":     {"$a", "a/${aws:username}", "${aws:PrincipalTag/x}/*"},
		"question mark":        {"a?", "a/?/b"},
		"other stars":          {"a*", "*/a", "a/*/b", "a/**", "a/b*", "a/*/*", "**"},
		"uppercase":            {"A", "team/App", "TEAM/*"},
		"control chars":        {"a\x00b", "a\x7f", "a\x1b"},
		"host":                 {"123456789012.dkr.ecr.eu-west-1.amazonaws.com/a", "ghcr.io/a", "ghcr.io:443/a", "localhost:5000/a", "localhost/a", "localhost", "a.b/*"},
		"digest":               {"a@sha256:abcd", "a@sha256"},
		"arn fragments":        {"arn:aws:ecr:eu-west-1:123456789012:repository/a", "repository/a:b"},
		"bad separators":       {"x/a..b", "x/a.-b", "-a", "a-", "_a", "a_", "x/.a", "x/a."},
		"non-ascii":            {"café", "ａ"},
		"too long":             {strings.Repeat("a", MaxRegistryRepoName+1)},
		"other punctuation":    {"a,b", "a;b", "a#b", "a+b", "a=b", "a&b", "a|b", "a'b", `a"b`, "a!b", "a~b", "a^b", "a[b]", "a(b)", "a<b>", "a@b"},
		"url":                  {"https://a/b", "//a"},
		"wildcard only":        {"/*"},
		"wildcard needs slash": {"a*"},
	}
	for class, cases := range invalid {
		for _, c := range cases {
			if RegistryPathProblem(c) == "" {
				t.Errorf("%s: %q accepted", class, c)
			}
		}
	}
}

// Validation reads the entries as given: one that would become valid once
// trimmed, lowercased or cleaned is refused, never normalised into validity.
func TestRegistryValidationBeforeNormalisation(t *testing.T) {
	for _, raw := range []string{"Team/App", " team/app", "team/app ", "team//app", "team/./app", "/team/app", "team/app/", "TEAM/*", "team/app/\t"} {
		if _, problems := CheckRegistryList("registry.access.read", []string{"ok", raw}); len(problems) != 1 {
			t.Errorf("%q: problems %v, want one", raw, problems)
		}
	}
	sp := RunSpec{Image: Image{Ref: "alpine"}, Workload: Workload{Command: []string{"true"}},
		Registry: &Registry{Access: &RegistryAccess{Read: []string{"Team/App"}}}}
	err := sp.Normalize(BuiltinDefaults)
	if err == nil || !strings.Contains(err.Error(), `registry.access.read[0] "Team/App"`) {
		t.Fatalf("Normalize: %v", err)
	}
	if sp.Registry.Access.Read[0] != "Team/App" {
		t.Fatalf("a refused access was rewritten: %v", sp.Registry.Access.Read)
	}
}

func TestRegistryListBounds(t *testing.T) {
	list := make([]string, MaxRegistryAccessEntries+1)
	for i := range list {
		list[i] = fmt.Sprintf("r%d", i)
	}
	if _, p := CheckRegistryList("x", list[:MaxRegistryAccessEntries]); p != nil {
		t.Fatalf("%d entries: %v", MaxRegistryAccessEntries, p)
	}
	if _, p := CheckRegistryList("x", list); len(p) != 1 || !strings.Contains(p[0], "at most 32") {
		t.Fatalf("%d entries: %v", len(list), p)
	}
	// Duplicates count: the bound is on what was sent.
	dup := slices.Repeat([]string{"a"}, MaxRegistryAccessEntries+1)
	if _, p := CheckRegistryList("x", dup); p == nil {
		t.Fatal("33 duplicates accepted")
	}
}

func TestRegistryCanonical(t *testing.T) {
	for _, c := range []struct{ in, want []string }{
		{nil, []string{}},
		{[]string{}, []string{}},
		{[]string{"b", "a", "b"}, []string{"a", "b"}},
		{[]string{"a/b", "a/*", "a/b/*", "a/b/c"}, []string{"a/*"}},
		// a/* does not subsume a itself, nor ab/c.
		{[]string{"a/*", "a", "ab/c", "ab/*"}, []string{"a", "a/*", "ab/*"}},
		{[]string{"x/y/*", "x/*", "x/y"}, []string{"x/*"}},
		{[]string{"x/y/*", "x/y"}, []string{"x/y", "x/y/*"}},
		{[]string{"a_b/*", "a/b", "a-b/c", "a/b.c"}, []string{"a-b/c", "a/b", "a/b.c", "a_b/*"}},
	} {
		got, p := CheckRegistryList("x", c.in)
		if p != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%q: %q %v, want %q", c.in, got, p, c.want)
		}
	}
}

func TestRegistryEntryWithin(t *testing.T) {
	for _, c := range []struct {
		e, c string
		want bool
	}{
		{"x", "x", true},
		{"x/a", "x/*", true},
		{"x/a/b", "x/*", true},
		{"x/a/*", "x/*", true},
		{"x/*", "x/*", true},
		{"x", "x/*", false},
		{"xy/a", "x/*", false},
		{"xy", "x/*", false},
		{"x/*", "x", false},
		{"x/a", "x", false},
		{"x/*", "x/a/*", false},
		{"x/a", "x/a/*", false},
		{"y/x/a", "x/*", false},
	} {
		if got := RegistryEntryWithin(c.e, c.c); got != c.want {
			t.Errorf("%q within %q: %t", c.e, c.c, got)
		}
	}
}

// randomRegistryEntry draws from a small alphabet so that prefixes,
// overlaps and near-misses (x vs xy) are common.
func randomRegistryEntry(r *rand.Rand) string {
	segs := []string{"x", "xy", "a", "b", "a_b", "x-y"}
	n := 1 + r.IntN(3)
	parts := make([]string, n)
	for i := range parts {
		parts[i] = segs[r.IntN(len(segs))]
	}
	e := strings.Join(parts, "/")
	if r.IntN(2) == 0 {
		e += "/*"
	}
	return e
}

// matchesPath: entry e grants concrete repository p (the reference
// semantics, by segments).
func matchesPath(e, p string) bool {
	stem, wild := strings.CutSuffix(e, "/*")
	if !wild {
		return e == p
	}
	es, ps := strings.Split(stem, "/"), strings.Split(p, "/")
	return len(ps) > len(es) && slices.Equal(ps[:len(es)], es)
}

// RegistryEntryWithin agrees with set inclusion over concrete paths, and a
// request is within its ceiling (and push within read) iff every entry is.
func TestRegistryContainmentProperty(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	segs := []string{"x", "xy", "a", "b", "a_b", "x-y", "z"}
	var universe []string
	var walk func(prefix string, depth int)
	walk = func(prefix string, depth int) {
		if depth == 0 {
			return
		}
		for _, s := range segs {
			p := s
			if prefix != "" {
				p = prefix + "/" + s
			}
			universe = append(universe, p)
			walk(p, depth-1)
		}
	}
	walk("", 4)
	for range 3000 {
		e, c := randomRegistryEntry(r), randomRegistryEntry(r)
		want := true
		for _, p := range universe {
			if matchesPath(e, p) && !matchesPath(c, p) {
				want = false
				break
			}
		}
		// x/* vs exact x: never within, though x/* covers no path x does.
		if got := RegistryEntryWithin(e, c); got != want {
			t.Fatalf("%q within %q: %t, by paths %t", e, c, got, want)
		}
	}
	list := func() []string {
		out := make([]string, r.IntN(5))
		for i := range out {
			out[i] = randomRegistryEntry(r)
		}
		return out
	}
	for range 3000 {
		ceiling := RegistryAccess{Read: CanonicalRegistryList(list()), Push: CanonicalRegistryList(list())}
		req, problems := RegistryAccess{Read: list(), Push: list()}.Canonical("a")
		if problems != nil {
			t.Fatal(problems)
		}
		wantIn := true
		for _, e := range req.Read {
			wantIn = wantIn && slices.ContainsFunc(ceiling.Read, func(c string) bool { return RegistryEntryWithin(e, c) })
		}
		for _, e := range req.Push {
			wantIn = wantIn && slices.ContainsFunc(ceiling.Push, func(c string) bool { return RegistryEntryWithin(e, c) })
		}
		out := req.OutsideCeiling("a", ceiling)
		if (len(out) == 0) != wantIn {
			t.Fatalf("request %v ceiling %v: problems %v, want within %t", req, ceiling, out, wantIn)
		}
		wantPush := true
		for _, e := range req.Push {
			wantPush = wantPush && slices.ContainsFunc(req.Read, func(c string) bool { return RegistryEntryWithin(e, c) })
		}
		if pr := req.PushOutsideRead("a"); (len(pr) == 0) != wantPush {
			t.Fatalf("request %v: push outside read %v, want ok %t", req, pr, wantPush)
		}
		// Canonicalisation never changes what a list grants.
		raw := list()
		canon := CanonicalRegistryList(raw)
		for _, p := range universe {
			a := slices.ContainsFunc(raw, func(e string) bool { return matchesPath(e, p) })
			b := slices.ContainsFunc(canon, func(e string) bool { return matchesPath(e, p) })
			if a != b {
				t.Fatalf("%v -> %v changes %q", raw, canon, p)
			}
		}
	}
}

// No partial acceptance: one entry outside makes the whole request fail,
// and the request is left as it was.
func TestRegistryNoPartialAcceptance(t *testing.T) {
	ceiling := RegistryAccess{Read: []string{"team/*"}, Push: []string{"team/app"}}
	req := RegistryAccess{Read: []string{"team/app", "other/app"}, Push: []string{"team/app"}}
	if p := req.OutsideCeiling("registry.access", ceiling); len(p) != 1 || !strings.Contains(p[0], `"other/app"`) {
		t.Fatalf("problems %v", p)
	}
	if len(req.Read) != 2 {
		t.Fatal("request narrowed")
	}
	req = RegistryAccess{Read: []string{"team/*"}, Push: []string{"team/app", "team/lib"}}
	if p := req.OutsideCeiling("registry.access", ceiling); len(p) != 1 || p[0] != `registry.access.push "team/lib": outside the integration's push ceiling` {
		t.Fatalf("problems %v", p)
	}
}

func TestRegistrySpecNormalize(t *testing.T) {
	base := func(a *Registry) RunSpec {
		return RunSpec{Image: Image{Ref: "alpine"}, Workload: Workload{Command: []string{"true"}}, Registry: a}
	}
	sp := base(&Registry{Access: &RegistryAccess{Read: []string{"b", "a/*", "a/x"}, Push: []string{"a/x"}}})
	if err := sp.Normalize(BuiltinDefaults); err != nil {
		t.Fatal(err)
	}
	if want := (RegistryAccess{Read: []string{"a/*", "b"}, Push: []string{"a/x"}}); !reflect.DeepEqual(*sp.Registry.Access, want) {
		t.Fatalf("canonical %+v", *sp.Registry.Access)
	}
	sp = base(&Registry{Access: &RegistryAccess{}})
	if err := sp.Normalize(BuiltinDefaults); err != nil || !sp.Registry.Access.Empty() {
		t.Fatalf("empty access: %v", err)
	}
	for name, c := range map[string]struct {
		r    *Registry
		want string
	}{
		"no access":        {&Registry{}, "registry.access is required"},
		"push not in read": {&Registry{Access: &RegistryAccess{Read: []string{"a"}, Push: []string{"a/b"}}}, `registry.access.push "a/b": not within registry.access.read`},
		"push star vs exact": {&Registry{Access: &RegistryAccess{Read: []string{"a"}, Push: []string{"a/*"}}},
			"not within registry.access.read"},
		"bad push": {&Registry{Access: &RegistryAccess{Push: []string{"a:b"}}}, `registry.access.push[0] "a:b"`},
		// Sent at push[0], canonical push[1]: the message quotes the entry, no index.
		"out of order": {&Registry{Access: &RegistryAccess{Read: []string{"a/*"}, Push: []string{"b/x", "a/y"}}},
			`registry.access.push "b/x": not within registry.access.read`},
	} {
		sp := base(c.r)
		if err := sp.Normalize(BuiltinDefaults); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// ECR's 256-character limit on <prefix>/<path>: an exact entry may reach
// it; a stem/* entry needs room for "/x" after the stem, so its limit is
// on prefix/stem plus two.
func TestRegistryNameLength(t *testing.T) {
	const prefix = "p"
	pad := func(n int) string { return strings.Repeat("a", n) }
	for _, c := range []struct {
		entry string
		ok    bool
	}{
		{pad(254), true},         // p/ + 254 = 256
		{pad(255), false},        // 257
		{pad(252) + "/*", true},  // p/ + 252 + /x = 256
		{pad(253) + "/*", false}, // 257
	} {
		problems := RegistryAccess{Read: []string{c.entry}, Push: []string{c.entry}}.RegistryNameProblems("registry.access", prefix)
		if c.ok != (len(problems) == 0) {
			t.Errorf("%d-byte entry %q...: problems %v, want ok %t", len(c.entry), c.entry[len(c.entry)-3:], problems, c.ok)
		}
		if !c.ok && (len(problems) != 2 || !strings.HasPrefix(problems[0], `registry.access.read "`) || !strings.Contains(problems[0], "longer than ECR's 256-character repository name")) {
			t.Errorf("problems %v", problems)
		}
	}
}
