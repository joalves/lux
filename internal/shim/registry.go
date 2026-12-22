package shim

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The registry proxy: the workload's only way to the operator's registry.
// It holds the registry token in this process's memory and adds it to the
// requests it forwards, for the repositories and methods the Run's scope
// allows. Nothing that authenticates anywhere reaches the workload: no
// token, no challenge, no presigned URL.

const (
	registryStatusPath = "/_lux/registry"
	// registryMaxInflight bounds concurrent upstream requests.
	registryMaxInflight = 64
	registryStall       = 120 * time.Second
	registryRetryAfter  = 5 // seconds
)

// OCI error codes the proxy answers with.
const (
	ociDenied      = "DENIED"
	ociUnavailable = "UNAVAILABLE"
	ociUnsupported = "UNSUPPORTED"
	ociTooMany     = "TOOMANYREQUESTS"
	ociUnknown     = "UNKNOWN"
)

type registryProxy struct {
	red *Redactor
	srv *http.Server
	// Two transports: the storage leg shares no connection, and no code
	// path that adds the token, with the registry leg.
	ecr, s3 *http.Transport
	// stall aborts a request whose body makes no progress for this long.
	stall time.Duration
	// onUnauthorized, if set before serving, is told that the registry
	// refused the scope's token: at most once per setScope, since a renewed
	// token keeps its revision, and from a request's goroutine, so it must
	// not block.
	onUnauthorized func(revision int)

	mu       sync.Mutex
	scope    *registryScope // nil before the first
	inflight map[*registryFlight]struct{}
	refused  bool // onUnauthorized was told about scope
}

func newRegistryProxy(red *Redactor) *registryProxy {
	roots, err := registryRoots(registryRootsPEM)
	if err != nil {
		panic(err) // the build is broken; never fall back to the system's
	}
	p := &registryProxy{
		red:      red,
		ecr:      registryTransport(roots),
		s3:       registryTransport(roots),
		stall:    registryStall,
		inflight: map[*registryFlight]struct{}{},
	}
	p.srv = &http.Server{Handler: p, ReadHeaderTimeout: 30 * time.Second}
	return p
}

// setScope replaces the scope for every later request and cancels the
// requests in flight that the new one refuses. An older revision, or a
// scope that cannot be right, is an error and changes nothing.
func (p *registryProxy) setScope(scope registryScope) error {
	s, err := scope.prepare()
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.scope != nil && s.revision < p.scope.revision {
		return fmt.Errorf("registry scope revision %d is older than %d", s.revision, p.scope.revision)
	}
	p.scope, p.refused = s, false
	for f := range p.inflight {
		if !f.allowedBy(s) {
			f.abort(errRegistryRescoped)
		}
	}
	return nil
}

func (p *registryProxy) current() *registryScope {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.scope
}

// listen serves on a loopback TCP address and on a unix socket only the
// given user can open. Both are bound when it returns.
func (p *registryProxy) listen(tcpAddr, socketPath string, uid, gid int) error {
	tcp, err := net.Listen("tcp", tcpAddr)
	if err != nil {
		return fmt.Errorf("registry proxy on %s: %w", tcpAddr, err)
	}
	os.Remove(socketPath)
	unix, err := net.Listen("unix", socketPath)
	if err != nil {
		tcp.Close()
		return fmt.Errorf("registry proxy: %w", err)
	}
	if err := cmp.Or(os.Chmod(socketPath, 0o600), os.Chown(socketPath, uid, gid)); err != nil {
		tcp.Close()
		unix.Close()
		return fmt.Errorf("registry proxy: %w", err)
	}
	for _, ln := range []net.Listener{tcp, unix} {
		go func() { _ = p.srv.Serve(ln) }()
	}
	return nil
}

func (p *registryProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// As in newServiceProxy: the registry may answer before it has read the
	// body, and an unread body closes the connection.
	_ = http.NewResponseController(w).EnableFullDuplex()
	r = trackBody(r)

	path, query, _ := strings.Cut(r.RequestURI, "?")
	switch {
	case r.Method == http.MethodConnect:
		registryError(w, r, http.StatusMethodNotAllowed, ociUnsupported, "CONNECT is not supported")
		return
	case !strings.HasPrefix(path, "/") || !printableASCII(r.RequestURI):
		registryError(w, r, http.StatusBadRequest, ociUnsupported, "want a plain path")
		return
	case path == registryStatusPath:
		if allowMethod(w, r, http.MethodGet) {
			p.serveStatus(w, r)
		}
		return
	case path == "/v2/":
		// Always 200 and no challenge: clients take the registry as
		// anonymous and never look for credentials.
		if allowMethod(w, r, http.MethodGet, http.MethodHead) {
			w.Header().Set("Docker-Distribution-API-Version", "registry/2.0")
			writeJSON(w, r, http.StatusOK, []byte("{}"))
		}
		return
	case strings.HasPrefix(path, "/v2/") && !p.current().ready():
		registryError(w, r, http.StatusServiceUnavailable, ociUnavailable, "registry access is not ready")
		return
	case r.Method == http.MethodDelete:
		registryError(w, r, http.StatusMethodNotAllowed, ociUnsupported, "DELETE is not supported")
		return
	}

	route, ok := parseRegistryPath(path)
	if !ok {
		registryError(w, r, http.StatusNotFound, ociUnsupported, "not a registry path this proxy serves")
		return
	}
	methods := registryMethods[route.kind]
	action, ok := methods[r.Method]
	if !ok {
		allowMethod(w, r, slices.Sorted(maps.Keys(methods))...)
		return
	}
	var mount registryMount
	if route.kind == registryUploads {
		var err error
		if mount, err = parseRegistryMount(query); err != nil {
			registryError(w, r, http.StatusBadRequest, ociUnsupported, "malformed query")
			return
		}
	}

	f, refusal := p.admit(w, r, route, action, mount.from)
	switch refusal {
	case http.StatusForbidden:
		registryError(w, r, http.StatusForbidden, ociDenied, r.Method+" "+route.name+" is outside this Run's registry access")
		return
	case http.StatusServiceUnavailable:
		registryError(w, r, http.StatusServiceUnavailable, ociUnavailable, "too many registry requests at once")
		return
	}
	defer f.finish()
	if route.kind == registryUploads {
		query = mount.query(f.scope.repoPrefix, f.from)
	}
	f.forward(w, query)
}

// admit judges a request and records it as in flight in one step, so a
// setScope either is what it is judged by or finds it to cancel. Without a
// flight it returns the status to refuse the request with.
func (p *registryProxy) admit(w http.ResponseWriter, r *http.Request, route registryRoute, action registryAction, from string) (f *registryFlight, refusal int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.scope.allows(route.name, action) {
		return nil, http.StatusForbidden
	}
	if len(p.inflight) >= registryMaxInflight {
		return nil, http.StatusServiceUnavailable
	}
	// A mount reads its source; without that right it is a normal upload.
	if from != "" && !p.scope.allows(from, registryRead) {
		from = ""
	}
	ctx, cancel := context.WithCancelCause(r.Context())
	f = &registryFlight{
		p: p, scope: p.scope, route: route, action: action, from: from,
		in: r.WithContext(ctx), cancel: cancel, rc: http.NewResponseController(w),
	}
	f.watch = time.AfterFunc(p.stall, func() { f.abort(errRegistryStalled) })
	f.watch.Stop()
	p.inflight[f] = struct{}{}
	return f, 0
}

// unauthorized: the registry answered 401 to s's token.
func (p *registryProxy) unauthorized(s *registryScope) {
	p.mu.Lock()
	tell := p.scope == s && !p.refused
	if tell {
		p.refused = true
	}
	p.mu.Unlock()
	if tell && p.onUnauthorized != nil {
		p.onUnauthorized(s.revision)
	}
}

func (p *registryProxy) serveStatus(w http.ResponseWriter, r *http.Request) {
	st := struct {
		Revision int      `json:"revision"`
		Ready    bool     `json:"ready"`
		Read     []string `json:"read"`
		Push     []string `json:"push"`
	}{Read: []string{}, Push: []string{}}
	if s := p.current(); s != nil {
		st.Revision, st.Ready, st.Read, st.Push = s.revision, s.ready(), s.read, s.push
	}
	b, _ := json.Marshal(st)
	writeJSON(w, r, http.StatusOK, b)
}

func allowMethod(w http.ResponseWriter, r *http.Request, methods ...string) bool {
	if slices.Contains(methods, r.Method) {
		return true
	}
	w.Header().Set("Allow", strings.Join(methods, ", "))
	registryError(w, r, http.StatusMethodNotAllowed, ociUnsupported, r.Method+" is not supported here")
	return false
}

func printableASCII(s string) bool {
	return !strings.ContainsFunc(s, func(c rune) bool { return c <= ' ' || c > '~' })
}

type ociError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type ociErrors struct {
	Errors []ociError `json:"errors"`
}

// registryError answers with an error of the proxy's own.
func registryError(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	writeOCIErrors(w, r, status, ociErrors{[]ociError{{Code: code, Message: "lux: " + msg}}})
}

func writeOCIErrors(w http.ResponseWriter, r *http.Request, status int, e ociErrors) {
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", strconv.Itoa(registryRetryAfter))
	}
	b, _ := json.Marshal(e)
	writeJSON(w, r, status, b)
}

func writeJSON(w http.ResponseWriter, r *http.Request, status int, b []byte) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(b)))
	if answerCloses(r) {
		h.Set("Connection", "close")
	}
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

var (
	errRegistryRescoped = errors.New("the Run's registry access changed")
	errRegistryStalled  = errors.New("the transfer stalled")
)
