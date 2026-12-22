package shim

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"
)

func registryTransport(roots *x509.CertPool) *http.Transport {
	return &http.Transport{
		// As for services: straight out, under the Run's egress rules.
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 120 * time.Second, // finishing an upload is slow
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSClientConfig:       &tls.Config{RootCAs: roots},
		// Bodies pass as they are: a decoded one no longer has its digest.
		DisableCompression: true,
	}
}

// Headers are passed by name only. Location and Link are not here: they
// go through registryScope.relocate.
var (
	registryRequestHeaders  = []string{"Accept", "Content-Type", "Content-Range", "Range", "User-Agent"}
	blobRequestHeaders      = []string{"Range", "User-Agent"}
	registryResponseHeaders = []string{
		"Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "Range", "Etag",
		"Docker-Content-Digest", "Docker-Distribution-Api-Version", "Docker-Upload-Uuid",
		"Oci-Subject", "Oci-Filters-Applied",
	}
)

func pickHeaders(from http.Header, names []string) http.Header {
	h := http.Header{}
	for _, k := range names {
		if vs := from[k]; len(vs) > 0 {
			h[k] = slices.Clone(vs)
		}
	}
	if h["User-Agent"] == nil {
		h.Set("User-Agent", "") // else net/http adds its own
	}
	return h
}

// registryFlight is one admitted request on its way through the registry.
type registryFlight struct {
	p      *registryProxy
	scope  *registryScope
	route  registryRoute
	action registryAction
	from   string // a mount's source, relative to the prefix

	in     *http.Request           // its context is the flight's
	cancel context.CancelCauseFunc // of that context
	rc     *http.ResponseController
	// watch fires when no body, in either direction, has moved for a while.
	watch *time.Timer

	mu       sync.Mutex
	started  bool // the response header is out
	complete bool // and its whole body
	ended    bool
}

func (f *registryFlight) allowedBy(s *registryScope) bool {
	return s.sameTarget(f.scope) && s.allows(f.route.name, f.action) && (f.from == "" || s.allows(f.from, registryRead))
}

// abort ends the flight from outside its handler. Cancelling the context
// frees the upstream side; reads and writes blocked on the workload's
// connection need a deadline, which outlives the request, so never after
// the handler has returned.
func (f *registryFlight) abort(cause error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ended {
		return
	}
	f.cancel(cause)
	if bodyUnread(f.in) {
		_ = f.rc.SetReadDeadline(time.Unix(1, 0))
	}
	if f.started {
		_ = f.rc.SetWriteDeadline(time.Unix(1, 0))
	}
}

// start claims the response for the upstream's answer; false when the
// flight was aborted first, and the client can still be told why.
func (f *registryFlight) start() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = f.in.Context().Err() == nil
	return f.started
}

func (f *registryFlight) finish() {
	f.mu.Lock()
	f.ended = true
	f.watch.Stop()
	unread := bodyUnread(f.in)
	if unread {
		// The transport may still be reading it; the connection closes.
		_ = f.rc.SetReadDeadline(time.Unix(1, 0))
	}
	if f.complete && f.in.Context().Err() != nil {
		// An abort that came too late: the connection may be used again.
		_ = f.rc.SetWriteDeadline(time.Time{})
	}
	f.cancel(nil)
	f.mu.Unlock()
	if unread {
		// Waits for that read, else net/http clears the deadline under it.
		// Not under f.mu: setScope waits for that with p.mu held.
		_ = f.in.Body.Close()
	}

	f.p.mu.Lock()
	delete(f.p.inflight, f)
	f.p.mu.Unlock()
}

// registryBody is a request body on its way up. The time between two
// reads is the upstream's to take the bytes, so it is watched as well.
type registryBody struct {
	io.ReadCloser
	f *registryFlight
}

func (b *registryBody) Read(p []byte) (int, error) {
	b.f.watch.Reset(b.f.p.stall)
	n, err := b.ReadCloser.Read(p)
	d := b.f.p.stall
	if err != nil {
		// The last bytes may still be going out, then the header is due.
		d += b.f.p.ecr.ResponseHeaderTimeout
	}
	b.f.watch.Reset(d)
	return n, err
}

// forward sends the request to the registry and answers with the result.
func (f *registryFlight) forward(w http.ResponseWriter, query string) {
	s := f.scope
	out := &http.Request{
		Method: f.in.Method,
		URL:    &url.URL{Scheme: "https", Host: s.host, Path: "/v2/" + s.repoPrefix + "/" + f.route.name + f.route.tail, RawQuery: query},
		Host:   s.host,
		Header: pickHeaders(f.in.Header, registryRequestHeaders),
	}
	if f.route.kind == registryUploads {
		// As a form, the body could name a mount the query check never saw.
		out.Header.Del("Content-Type")
	}
	out.Header.Set("Authorization", s.authorization())
	if f.in.Method != http.MethodGet && f.in.Method != http.MethodHead && f.in.ContentLength != 0 {
		out.Body, out.ContentLength = &registryBody{f.in.Body, f}, f.in.ContentLength
	}
	res, err := f.p.ecr.RoundTrip(out.WithContext(f.in.Context()))
	if err != nil {
		f.fail(w, "registry", err)
		return
	}
	defer res.Body.Close()

	switch {
	case res.StatusCode == http.StatusTemporaryRedirect && f.route.kind == registryBlob:
		f.followBlob(w, res)
	case res.StatusCode == http.StatusUnauthorized:
		// Passed on, a 401 would send the client after credentials that do
		// not exist.
		f.p.unauthorized(s)
		registryError(w, f.in, http.StatusServiceUnavailable, ociUnavailable, "the registry credential is being renewed")
	case res.StatusCode >= 400:
		f.passError(w, res)
	case res.StatusCode >= 200 && res.StatusCode < 300:
		h := f.responseHeaders(res.Header)
		if loc := res.Header.Get("Location"); loc != "" && f.route.kind != registryBlob {
			moved, ok := s.relocate(f.route.name, loc)
			// The query must stay as it is, so it cannot be redacted.
			if !ok || s.red.Redact(loc) != loc {
				f.badGateway(w, "the registry answered with a location outside this repository")
				return
			}
			h.Set("Location", moved)
		}
		if link, ok := s.relink(f.route.name, res.Header.Get("Link")); ok && s.red.Redact(link) == link {
			h.Set("Link", link)
		}
		f.stream(w, res, h)
	default:
		f.badGateway(w, "the registry answered with an unexpected redirect")
	}
}

// followBlob fetches a blob from the storage the registry redirected to:
// one hop, without the token. The presigned URL is itself a credential,
// so neither it nor the storage's error body is shown.
func (f *registryFlight) followBlob(w http.ResponseWriter, redirect *http.Response) {
	target := f.scope.blobTarget(redirect.Header.Get("Location"))
	if target == nil {
		f.badGateway(w, "the registry redirected a blob to a host that is not its storage")
		return
	}
	redirect.Body.Close()
	out := &http.Request{Method: f.in.Method, URL: target, Host: target.Host, Header: pickHeaders(f.in.Header, blobRequestHeaders)}
	res, err := f.p.s3.RoundTrip(out.WithContext(f.in.Context()))
	if err != nil {
		f.fail(w, "registry storage", err)
		return
	}
	defer res.Body.Close()
	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		h := f.responseHeaders(res.Header)
		h.Del("Docker-Content-Digest")
		if d := f.responseHeaders(redirect.Header).Get("Docker-Content-Digest"); d != "" {
			h.Set("Docker-Content-Digest", d)
		}
		f.stream(w, res, h)
	case res.StatusCode == http.StatusNotFound || res.StatusCode == http.StatusRequestedRangeNotSatisfiable || res.StatusCode >= 500:
		registryError(w, f.in, res.StatusCode, ociCode(res.StatusCode), "the registry's storage answered "+http.StatusText(res.StatusCode))
	default:
		f.badGateway(w, "the registry's storage refused the blob")
	}
}

// responseHeaders is what of an upstream header the client is shown.
func (f *registryFlight) responseHeaders(from http.Header) http.Header {
	h := http.Header{}
	for _, k := range registryResponseHeaders {
		for _, v := range from[k] {
			h.Add(k, f.scope.red.Redact(v))
		}
	}
	return h
}

// registryBuffers holds copy buffers of response bodies.
var registryBuffers = sync.Pool{New: func() any { b := make([]byte, 256<<10); return &b }}

// stream answers with res, each read passed on as it comes.
func (f *registryFlight) stream(w http.ResponseWriter, res *http.Response, h http.Header) {
	if !f.start() {
		f.fail(w, "registry", context.Cause(f.in.Context()))
		return
	}
	maps.Copy(w.Header(), h)
	if answerCloses(f.in) {
		w.Header().Set("Connection", "close")
	}
	w.WriteHeader(res.StatusCode)
	buf := registryBuffers.Get().(*[]byte)
	defer registryBuffers.Put(buf)
	for {
		f.watch.Reset(f.p.stall)
		n, rerr := res.Body.Read(*buf)
		if n > 0 {
			f.watch.Reset(f.p.stall)
			if _, err := w.Write((*buf)[:n]); err != nil {
				panic(http.ErrAbortHandler)
			}
			_ = f.rc.Flush()
		}
		if rerr == io.EOF {
			f.mu.Lock()
			f.complete = true
			f.mu.Unlock()
			return
		}
		if rerr != nil {
			// The status is out: only a broken connection says it failed.
			panic(http.ErrAbortHandler)
		}
	}
}

// maxRegistryErrorBody bounds what is read of an upstream error.
const maxRegistryErrorBody = 64 << 10

// passError answers with the registry's status and its own errors,
// redacted once decoded: JSON can spell a token in more ways than one.
// Any other body is replaced.
func (f *registryFlight) passError(w http.ResponseWriter, res *http.Response) {
	f.watch.Reset(f.p.stall)
	b, err := io.ReadAll(io.LimitReader(res.Body, maxRegistryErrorBody))
	if err != nil && f.in.Context().Err() != nil {
		f.fail(w, "registry", err)
		return
	}
	maps.Copy(w.Header(), f.responseHeaders(res.Header))
	var e ociErrors
	if json.Unmarshal(b, &e) != nil || len(e.Errors) == 0 {
		registryError(w, f.in, res.StatusCode, ociCode(res.StatusCode), "the registry answered "+http.StatusText(res.StatusCode))
		return
	}
	for i := range e.Errors {
		e.Errors[i].Code = f.redact(e.Errors[i].Code)
		e.Errors[i].Message = f.redact(e.Errors[i].Message)
	}
	writeOCIErrors(w, f.in, res.StatusCode, e)
}

// redact removes the token first: a workload secret that is part of it
// would otherwise break the match.
func (f *registryFlight) redact(s string) string {
	return f.p.red.Redact(f.scope.red.Redact(s))
}

func (f *registryFlight) badGateway(w http.ResponseWriter, msg string) {
	registryError(w, f.in, http.StatusBadGateway, ociUnavailable, msg)
}

// fail answers a request that got no response from what.
func (f *registryFlight) fail(w http.ResponseWriter, what string, err error) {
	switch cause := context.Cause(f.in.Context()); {
	case errors.Is(cause, errRegistryRescoped):
		registryError(w, f.in, http.StatusForbidden, ociDenied, cause.Error())
	case errors.Is(cause, errRegistryStalled):
		registryError(w, f.in, http.StatusGatewayTimeout, ociUnavailable, cause.Error())
	default:
		f.badGateway(w, what+" unreachable: "+f.redact(err.Error()))
	}
}

func ociCode(status int) string {
	switch {
	case status == http.StatusForbidden:
		return ociDenied
	case status == http.StatusTooManyRequests:
		return ociTooMany
	case status >= 500:
		return ociUnavailable
	}
	return ociUnknown
}

// trackBody makes bodyUnread know r's body.
func trackBody(r *http.Request) *http.Request {
	if r.ContentLength == 0 {
		return r
	}
	b := &eofBody{ReadCloser: r.Body}
	r.Body = b
	return r.WithContext(context.WithValue(r.Context(), eofBodyKey{}, b))
}

// answerCloses: the answer to r must close the connection. Its body is
// unread, or may have ended while abort set a read deadline, which then ends
// the whole connection's context. In this order: abort cancels first.
func answerCloses(r *http.Request) bool {
	return bodyUnread(r) || r.Context().Err() != nil
}
