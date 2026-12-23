package shim

import (
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/marcioapm/lux/internal/spec"
)

// registryKind is one endpoint of the distribution API.
type registryKind int

const (
	registryManifest registryKind = iota
	registryBlob
	registryUploads // where an upload starts
	registryUpload  // one upload in progress
	registryTags
	registryReferrers
)

type registryAction int

const (
	registryRead registryAction = iota + 1
	registryPush
)

// registryMethods is everything the proxy forwards, and the list a
// request's repository must be within.
var registryMethods = map[registryKind]map[string]registryAction{
	registryManifest:  {http.MethodGet: registryRead, http.MethodHead: registryRead, http.MethodPut: registryPush},
	registryBlob:      {http.MethodGet: registryRead, http.MethodHead: registryRead},
	registryUploads:   {http.MethodPost: registryPush},
	registryUpload:    {http.MethodPatch: registryPush, http.MethodPut: registryPush, http.MethodGet: registryPush},
	registryTags:      {http.MethodGet: registryRead},
	registryReferrers: {http.MethodGet: registryRead},
}

var (
	registryTagRe      = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)
	registryDigestRe   = regexp.MustCompile(`^(?:sha256:[0-9a-f]{64}|sha512:[0-9a-f]{128})$`)
	registryUploadIDRe = regexp.MustCompile(`^[A-Za-z0-9._=-]+$`)
	registryBucketRe   = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]*$`)
)

// registryRoute is a parsed /v2/<name><tail>.
type registryRoute struct {
	kind registryKind
	name string
	tail string // from the slash after name
}

// parseRegistryPath matches a path as it was sent, still escaped: no
// pattern admits a %, and nothing is decoded or cleaned. It reads from the
// right, because a repository name may itself contain "blobs" or "tags".
func parseRegistryPath(path string) (registryRoute, bool) {
	rest, ok := strings.CutPrefix(path, "/v2/")
	if !ok {
		return registryRoute{}, false
	}
	segs := strings.Split(rest, "/")
	n := len(segs)
	if n < 3 {
		return registryRoute{}, false
	}
	rt, tail := registryRoute{}, 2
	last := segs[n-1]
	switch parent := segs[n-2]; {
	case parent == "manifests" && (registryTagRe.MatchString(last) || registryDigestRe.MatchString(last)):
		rt.kind = registryManifest
	case parent == "blobs" && registryDigestRe.MatchString(last):
		rt.kind = registryBlob
	case parent == "tags" && last == "list":
		rt.kind = registryTags
	case parent == "referrers" && registryDigestRe.MatchString(last):
		rt.kind = registryReferrers
	case parent == "uploads" && segs[n-3] == "blobs" && last == "":
		rt.kind, tail = registryUploads, 3
	case parent == "uploads" && segs[n-3] == "blobs" && last != "." && last != ".." && registryUploadIDRe.MatchString(last):
		rt.kind, tail = registryUpload, 3
	default:
		return registryRoute{}, false
	}
	rt.name = strings.Join(segs[:n-tail], "/")
	if spec.RegistryRepoPrefixProblem(rt.name) != "" {
		return registryRoute{}, false
	}
	rt.tail = "/" + strings.Join(segs[n-tail:], "/")
	return rt, true
}

// registryWithin: repository name is granted by an entry of list.
func registryWithin(name string, list []string) bool {
	return slices.ContainsFunc(list, func(e string) bool { return spec.RegistryEntryWithin(name, e) })
}

// relocate turns a URL of repository name on the registry, absolute or
// path-only, into the workload's form of it. The query is the registry's
// upload state and is kept byte for byte. False: it points elsewhere.
func (s *registryScope) relocate(name, loc string) (string, bool) {
	path, query, hasQuery := strings.Cut(loc, "?")
	const scheme = "https://"
	if len(path) >= len(scheme) && strings.EqualFold(path[:len(scheme)], scheme) {
		host, p, ok := strings.Cut(path[len(scheme):], "/")
		if !ok || !strings.EqualFold(strings.TrimSuffix(host, ":443"), strings.TrimSuffix(s.host, ":443")) {
			return "", false
		}
		path = "/" + p
	}
	rest, ok := strings.CutPrefix(path, "/v2/"+s.repoPrefix+"/")
	if !ok {
		return "", false
	}
	path = "/v2/" + rest
	if rt, ok := parseRegistryPath(path); !ok || rt.name != name {
		return "", false
	}
	if hasQuery {
		path += "?" + query
	}
	return path, true
}

// relink is relocate for a pagination header, <url>; rel="next".
func (s *registryScope) relink(name, link string) (string, bool) {
	target, params, ok := strings.Cut(strings.TrimPrefix(link, "<"), ">")
	if !ok || !strings.HasPrefix(link, "<") || strings.ContainsAny(params, "<,") {
		return "", false
	}
	target, ok = s.relocate(name, target)
	return "<" + target + ">" + params, ok
}

// blobTarget is a blob redirect's URL when it is a bucket of the
// registry's region on S3, nil for anything else.
func (s *registryScope) blobTarget(loc string) *url.URL {
	u, err := url.Parse(loc)
	if err != nil || u.Scheme != "https" || u.User != nil || (u.Port() != "" && u.Port() != "443") {
		return nil
	}
	host := strings.ToLower(u.Hostname())
	for _, infix := range []string{".s3.dualstack.", ".s3."} {
		if bucket, ok := strings.CutSuffix(host, infix+s.region+".amazonaws.com"); ok && registryBucketRe.MatchString(bucket) {
			return u
		}
	}
	return nil
}

// registryMount is the query of an upload's start, with a mount's source
// apart: from is "" unless the query names exactly one valid mount.
type registryMount struct {
	raw          string // the query as sent, when it mentions no mount
	others       url.Values
	digest, from string
}

func parseRegistryMount(raw string) (registryMount, error) {
	q, err := url.ParseQuery(raw)
	if err != nil {
		return registryMount{}, err
	}
	digest, from := q["mount"], q["from"]
	before := len(q)
	for k := range q {
		if strings.EqualFold(k, "mount") || strings.EqualFold(k, "from") {
			delete(q, k)
		}
	}
	if len(q) == before {
		return registryMount{raw: raw}, nil
	}
	m := registryMount{others: q}
	if len(digest) == 1 && len(from) == 1 && registryDigestRe.MatchString(digest[0]) && spec.RegistryRepoPrefixProblem(from[0]) == "" {
		m.digest, m.from = digest[0], from[0]
	}
	return m, nil
}

// query is what the registry is sent: the mount only when from is set.
func (m registryMount) query(repoPrefix, from string) string {
	if m.others == nil {
		return m.raw
	}
	if from != "" {
		m.others.Set("mount", m.digest)
		m.others.Set("from", repoPrefix+"/"+from)
	}
	return m.others.Encode()
}
