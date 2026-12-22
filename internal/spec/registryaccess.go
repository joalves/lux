package spec

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// Registry is a Run's access to the operator's registry, beyond the pull
// of its own image: the repository paths its integration asks for.
type Registry struct {
	Access *RegistryAccess `json:"access,omitempty" yaml:"access,omitempty" doc:"The repository paths this Run may read and push, relative to its integration's repository prefix. Only a service account with an operator-configured ceiling may set it, and only within that ceiling. Omitted: no registry grant (the Run behaves as before). The Run gets a registry proxy at $LUX_REGISTRY (127.0.0.1:40999) that allows exactly these paths and holds the registry's token; the workload never sees it."`
}

// RegistryAccess is a list of repository paths per action. Each entry is
// an exact path (team/app) or a literal stem then /* (team/*: every
// repository below team/, not team itself).
type RegistryAccess struct {
	Read []string `json:"read" yaml:"read" doc:"Paths the Run may pull from. At most 32."`
	Push []string `json:"push" yaml:"push" doc:"Paths the Run may push to; each must also be within read. At most 32."`
}

const (
	// MaxRegistryAccessEntries bounds each list of a request or a ceiling.
	MaxRegistryAccessEntries = 32
	// MaxRegistryRepoName is ECR's repository name limit.
	MaxRegistryRepoName = 256
	registryWildcard    = "/*"
)

// registrySegment is one path segment; ECR's repository name pattern is
// these joined by "/".
var registrySegmentRe = regexp.MustCompile(`^[a-z0-9]+(?:[._-][a-z0-9]+)*$`)

// RegistryPathProblem says why raw is not a registry path entry, or "".
// It never trims, folds case or cleans: what it accepts is used as is.
func RegistryPathProblem(raw string) string {
	if raw == "" {
		return "empty"
	}
	if len(raw) > MaxRegistryRepoName {
		return fmt.Sprintf("longer than %d bytes", MaxRegistryRepoName)
	}
	stem := strings.TrimSuffix(raw, registryWildcard)
	if stem == "" {
		return "a wildcard needs a literal stem before /*"
	}
	for i, seg := range strings.Split(stem, "/") {
		if seg == "" {
			return "empty segment (leading, trailing or doubled /)"
		}
		if !registrySegmentRe.MatchString(seg) {
			return fmt.Sprintf("segment %q: want lowercase letters and digits, single '.', '_' or '-' between them; '*' only as a final /*", seg)
		}
		// Docker reads a first component with a '.' (or localhost) as a
		// registry host: a path is relative to the registry, never one.
		if i == 0 && (strings.Contains(seg, ".") || seg == "localhost") {
			return fmt.Sprintf("first segment %q looks like a registry host: paths are relative to the integration's prefix", seg)
		}
	}
	return ""
}

// RegistryRepoPrefixProblem is RegistryPathProblem for an exact path only.
func RegistryRepoPrefixProblem(raw string) string {
	if strings.HasSuffix(raw, registryWildcard) {
		return "a prefix is an exact path, without /*"
	}
	return RegistryPathProblem(raw)
}

// registryStem is an entry's literal part and whether it is a /* entry.
func registryStem(e string) (string, bool) {
	stem, ok := strings.CutSuffix(e, registryWildcard)
	return stem, ok
}

// RegistryEntryWithin: valid entry e is granted by valid entry c. Exact
// entries match only themselves; stem/* matches itself and every path,
// exact or /*, strictly below stem/.
func RegistryEntryWithin(e, c string) bool {
	if e == c {
		return true
	}
	stem, wild := registryStem(c)
	if !wild {
		return false
	}
	inner, _ := registryStem(e)
	return strings.HasPrefix(inner, stem+"/")
}

// registryEntryWithinAny: e is within some entry of list.
func registryEntryWithinAny(e string, list []string) bool {
	return slices.ContainsFunc(list, func(c string) bool { return RegistryEntryWithin(e, c) })
}

// CheckRegistryList validates every raw entry of one list (at says where,
// e.g. registry.access.read) and only then, when all are valid, returns
// it canonical: sorted, deduplicated, without entries another subsumes.
func CheckRegistryList(at string, raw []string) ([]string, []string) {
	var problems []string
	if len(raw) > MaxRegistryAccessEntries {
		return nil, []string{fmt.Sprintf("%s: %d entries, at most %d", at, len(raw), MaxRegistryAccessEntries)}
	}
	for i, e := range raw {
		if p := RegistryPathProblem(e); p != "" {
			problems = append(problems, fmt.Sprintf("%s[%d] %q: %s", at, i, e, p))
		}
	}
	if len(problems) > 0 {
		return nil, problems
	}
	return CanonicalRegistryList(raw), nil
}

// CanonicalRegistryList is a list of valid entries sorted, deduplicated
// and without entries another subsumes. Never empty-to-nil: [] stays [].
func CanonicalRegistryList(list []string) []string {
	sorted := slices.Clone(list)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	out := make([]string, 0, len(sorted))
	for _, e := range sorted {
		if !slices.ContainsFunc(sorted, func(c string) bool { return c != e && RegistryEntryWithin(e, c) }) {
			out = append(out, e)
		}
	}
	return out
}

// Canonical checks both lists (as at.read and at.push) and returns the
// access canonical, or every problem. Push within read is Within's.
func (a RegistryAccess) Canonical(at string) (RegistryAccess, []string) {
	read, p1 := CheckRegistryList(at+".read", a.Read)
	push, p2 := CheckRegistryList(at+".push", a.Push)
	if problems := append(p1, p2...); len(problems) > 0 {
		return RegistryAccess{}, problems
	}
	return RegistryAccess{Read: read, Push: push}, nil
}

// Empty: no entry in either list.
func (a RegistryAccess) Empty() bool { return len(a.Read) == 0 && len(a.Push) == 0 }

// PushOutsideRead lists the push entries (of a valid access) its own read
// does not cover: pushing an image reads it too. This and the checks
// below run on canonical lists, whose indexes are not the ones sent, so
// their messages quote the entry only.
func (a RegistryAccess) PushOutsideRead(at string) []string {
	var problems []string
	for _, e := range a.Push {
		if !registryEntryWithinAny(e, a.Read) {
			problems = append(problems, fmt.Sprintf("%s.push %q: not within %s.read; pushing needs read too", at, e, at))
		}
	}
	return problems
}

// OutsideCeiling lists every entry of a valid request that ceiling does
// not grant, per action. A caller refuses the whole request on any.
func (a RegistryAccess) OutsideCeiling(at string, ceiling RegistryAccess) []string {
	var problems []string
	for _, e := range a.Read {
		if !registryEntryWithinAny(e, ceiling.Read) {
			problems = append(problems, fmt.Sprintf("%s.read %q: outside the integration's read ceiling", at, e))
		}
	}
	for _, e := range a.Push {
		if !registryEntryWithinAny(e, ceiling.Push) {
			problems = append(problems, fmt.Sprintf("%s.push %q: outside the integration's push ceiling", at, e))
		}
	}
	return problems
}

// RegistryNameProblems checks each entry's full repository name,
// prefix/path, against ECR's length limit: a /* entry needs room for at
// least "/x" after its stem.
func (a RegistryAccess) RegistryNameProblems(at, prefix string) []string {
	var problems []string
	check := func(list string, entries []string) {
		for _, e := range entries {
			stem, wild := registryStem(e)
			n := len(prefix) + 1 + len(stem)
			if wild {
				n += 2
			}
			if n > MaxRegistryRepoName {
				problems = append(problems, fmt.Sprintf("%s.%s %q: %s/%s is longer than ECR's %d-character repository name", at, list, e, prefix, stem, MaxRegistryRepoName))
			}
		}
	}
	check("read", a.Read)
	check("push", a.Push)
	return problems
}
