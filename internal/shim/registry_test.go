package shim

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

const testPresigned = "X-Amz-Signature=presigned%2Fsecret"

// registryFakes is a registry proxy with a fake registry and a fake
// storage behind it, both TLS. Every host but the registry's reaches the
// storage, so a redirect the proxy should refuse would be served.
//
// A handler that waits for its request to be cancelled must then panic: if
// it returned, the body would end cleanly and the proxy could still see that.
type registryFakes struct {
	t     *testing.T
	proxy *registryProxy
	url   string // the proxy's
	cert  tls.Certificate

	mu       sync.Mutex
	ecr, s3  http.HandlerFunc
	ecrSeen  []*http.Request
	s3Seen   []*http.Request
	received []string // request bodies of ecrSeen, by default handlers
}

func newRegistryFakes(t *testing.T) *registryFakes {
	t.Helper()
	cert, roots := registryTestCert(t)
	f := &registryFakes{t: t, cert: cert}
	f.ecr, f.s3 = f.serveECR, f.serveS3
	start := func(seen *[]*http.Request, h *http.HandlerFunc, h2 bool) string {
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			f.mu.Lock()
			*seen = append(*seen, r)
			handle := *h
			f.mu.Unlock()
			handle(w, r)
		}))
		srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
		srv.EnableHTTP2 = h2
		srv.StartTLS()
		t.Cleanup(srv.Close)
		return srv.Listener.Addr().String()
	}
	ecrAddr, s3Addr := start(&f.ecrSeen, &f.ecr, true), start(&f.s3Seen, &f.s3, false)

	f.proxy = newRegistryProxy(NewRedactor(map[string]string{"WORKLOAD": "workload-secret"}))
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		to := s3Addr
		if addr == testRegistryHost+":443" {
			to = ecrAddr
		}
		return (&net.Dialer{}).DialContext(ctx, network, to)
	}
	for _, tr := range []*http.Transport{f.proxy.ecr, f.proxy.s3} {
		tr.DialContext = dial
		tr.TLSClientConfig.RootCAs = roots
		t.Cleanup(tr.CloseIdleConnections)
	}
	front := httptest.NewServer(f.proxy)
	t.Cleanup(front.Close)
	f.url = front.URL
	f.setScope(testRegistryScope())
	return f
}

func registryTestCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true,
		DNSNames: []string{"*.example.com", "*.amazonaws.com", "*.s3.eu-west-1.amazonaws.com", "*.s3.dualstack.eu-west-1.amazonaws.com",
			"*.s3.us-east-1.amazonaws.com", "*.eu-west-1.amazonaws.com", testBucketHost + ".example.com"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, roots
}

// scopedRegistryProxy is a proxy without the fakes.
func scopedRegistryProxy(t *testing.T, s registryScope) *registryProxy {
	t.Helper()
	p := newRegistryProxy(NewRedactor(nil))
	if err := p.setScope(s); err != nil {
		t.Fatal(err)
	}
	return p
}

func (f *registryFakes) setScope(s registryScope) {
	f.t.Helper()
	if err := f.proxy.setScope(s); err != nil {
		f.t.Fatal(err)
	}
}

func (f *registryFakes) handleECR(h http.HandlerFunc) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ecr = h
}

func (f *registryFakes) handleS3(h http.HandlerFunc) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.s3 = h
}

// seen returns, and forgets, the requests that reached the fakes.
func (f *registryFakes) seen() (ecr, s3 []*http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ecr, s3 = f.ecrSeen, f.s3Seen
	f.ecrSeen, f.s3Seen = nil, nil
	return ecr, s3
}

// awaitECR waits for n requests to reach the registry, and forgets them.
func (f *registryFakes) awaitECR(n int) (ecr []*http.Request) {
	for deadline := time.Now().Add(20 * time.Second); len(ecr) < n && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		more, _ := f.seen()
		ecr = append(ecr, more...)
	}
	return ecr
}

// serveECR answers as ECR does: 201 to a PATCH, 307 to a blob GET.
func (f *registryFakes) serveECR(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.received = append(f.received, string(b))
	f.mu.Unlock()
	path := r.URL.Path
	dir := path[:strings.LastIndex(path, "/")+1]
	switch {
	case r.Method == "POST":
		w.Header().Set("Location", path+"id1?_state=s0")
		w.Header().Set("Docker-Upload-Uuid", "id1")
		w.WriteHeader(202)
	case r.Method == "PATCH":
		w.Header().Set("Location", path+"?_state=s1")
		w.Header().Set("Range", "0-4")
		w.WriteHeader(201)
	case r.Method == "PUT":
		w.Header().Set("Docker-Content-Digest", testDigest)
		w.WriteHeader(201)
	case strings.HasSuffix(dir, "/blobs/"):
		w.Header().Set("Docker-Content-Digest", testDigest)
		w.Header().Set("Location", "https://"+testBucketHost+"/layer?"+testPresigned)
		w.WriteHeader(307)
	default:
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
		io.WriteString(w, "{}")
	}
}

func (f *registryFakes) serveS3(w http.ResponseWriter, r *http.Request) {
	http.ServeContent(w, r, "", time.Time{}, strings.NewReader("0123456789"))
}

// answerWith answers with a status and headers only.
func answerWith(status int, header ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < len(header); i += 2 {
			w.Header().Set(header[i], header[i+1])
		}
		w.WriteHeader(status)
	}
}

type registryAnswer struct {
	status int
	header http.Header
	body   string
}

func (a registryAnswer) String() string {
	return fmt.Sprintf("%d %v %q", a.status, a.header, a.body)
}

// ociError is the code of an error answer in the OCI shape, or "".
func (a registryAnswer) ociError() string {
	var e ociErrors
	if json.Unmarshal([]byte(a.body), &e) != nil || len(e.Errors) != 1 || a.header.Get("Content-Type") != "application/json" {
		return ""
	}
	return e.Errors[0].Code
}

func (f *registryFakes) do(method, path, body string, header ...string) registryAnswer {
	f.t.Helper()
	a, err := f.send(method, path, strings.NewReader(body), header...)
	if err != nil {
		f.t.Fatalf("%s %s: %v", method, path, err)
	}
	return a
}

// send returns an error also when the answer's body does not end cleanly.
func (f *registryFakes) send(method, path string, body io.Reader, header ...string) (registryAnswer, error) {
	req, err := http.NewRequest(method, f.url+path, body)
	if err != nil {
		return registryAnswer{}, err
	}
	for i := 0; i < len(header); i += 2 {
		req.Header.Add(header[i], header[i+1])
	}
	res, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return registryAnswer{}, err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	return registryAnswer{res.StatusCode, res.Header, string(b)}, err
}

// raw sends a request target as is.
func (f *registryFakes) raw(method, target string) registryAnswer {
	f.t.Helper()
	c := dialRegistry(f.t, strings.TrimPrefix(f.url, "http://"))
	defer c.Close()
	fmt.Fprintf(c, "%s %s HTTP/1.1\r\nHost: evil.example\r\nConnection: close\r\n\r\n", method, target)
	res, err := http.ReadResponse(bufio.NewReader(c), &http.Request{Method: method})
	if err != nil {
		f.t.Fatalf("%s %s: %v", method, target, err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return registryAnswer{res.StatusCode, res.Header, string(b)}
}

// dialRegistry returns a connection for the caller to close, before the
// server: that waits for it.
func dialRegistry(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	c.SetDeadline(time.Now().Add(20 * time.Second))
	return c
}

// reservedAddr is a loopback address to listen on that no other process is
// given: a socket stays bound to it but never listens, and with
// SO_REUSEADDR on both, as Go sets it, a listener may still bind it.
func reservedAddr(t *testing.T) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { syscall.Close(fd) })
	if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("127.0.0.1:%d", sa.(*syscall.SockaddrInet4).Port)
}

func (f *registryFakes) nothingForwarded(what string) {
	f.t.Helper()
	if ecr, s3 := f.seen(); len(ecr)+len(s3) != 0 {
		f.t.Errorf("%s: forwarded, %d to the registry and %d to storage", what, len(ecr), len(s3))
	}
}

func TestRegistryProxyGrammar(t *testing.T) {
	f := newRegistryFakes(t)
	const repo = "/v2/team/app"
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GET", "/manifests/v1", 200}, {"HEAD", "/manifests/v1", 200}, {"PUT", "/manifests/v1", 201},
		{"GET", "/manifests/" + testDigest512, 200},
		{"GET", "/blobs/" + testDigest, 200}, {"HEAD", "/blobs/" + testDigest, 200},
		{"POST", "/blobs/uploads/", 202},
		{"PATCH", "/blobs/uploads/id1", 201}, {"PUT", "/blobs/uploads/id1?digest=" + testDigest, 201}, {"GET", "/blobs/uploads/id1", 200},
		{"GET", "/tags/list?n=5&last=a%2fb", 200}, {"GET", "/referrers/" + testDigest, 200},
	} {
		a := f.do(tc.method, repo+tc.path, "")
		ecr, _ := f.seen()
		if a.status != tc.status || len(ecr) != 1 {
			t.Errorf("%s %s: %v, %d forwarded", tc.method, tc.path, a, len(ecr))
			continue
		}
		if r := ecr[0]; r.Method != tc.method || r.RequestURI != "/v2/org/base/team/app"+tc.path || r.Host != testRegistryHost {
			t.Errorf("%s %s: forwarded %s %s to %s", tc.method, tc.path, r.Method, r.RequestURI, r.Host)
		}
	}

	refused := func(method, target string, status int) {
		t.Helper()
		if a := f.raw(method, target); a.status != status || (method != "HEAD" && a.ociError() == "") {
			t.Errorf("%s %s: %v, want %d", method, target, a, status)
		}
		f.nothingForwarded(method + " " + target)
	}
	for _, path := range badRegistryPaths {
		for _, method := range []string{"GET", "PUT"} {
			refused(method, path, 404)
		}
	}
	for _, path := range []string{"/v2/", "/v2/_catalog", repo + "/manifests/v1", repo + "/blobs/" + testDigest, repo + "/blobs/uploads/id1", "/other"} {
		refused("DELETE", path, 405)
	}
	for _, r := range [][2]string{
		{"POST", "/manifests/v1"}, {"PATCH", "/manifests/v1"}, {"OPTIONS", "/manifests/v1"}, {"PUT", "/blobs/" + testDigest},
		{"GET", "/blobs/uploads/"}, {"PUT", "/blobs/uploads/"}, {"POST", "/blobs/uploads/id1"}, {"HEAD", "/blobs/uploads/id1"},
		{"HEAD", "/tags/list"}, {"POST", "/tags/list"}, {"HEAD", "/referrers/" + testDigest},
	} {
		refused(r[0], repo+r[1], 405)
	}
	refused("POST", "/v2/", 405)
	refused("CONNECT", testRegistryHost+":443", 405)
	refused("CONNECT", repo+"/manifests/v1", 405)
	refused("GET", "http://"+testRegistryHost+repo+"/manifests/v1", 400)
	refused("GET", "https://evil.example"+repo+"/manifests/v1", 400)
	refused("GET", repo+"/manifests/v\xc3\xa9", 400)
	refused("POST", repo+"/blobs/uploads/?mount=%zz", 400)
}

func TestRegistryProxyScope(t *testing.T) {
	f := newRegistryFakes(t)
	read := [][2]string{{"GET", "/manifests/v1"}, {"HEAD", "/manifests/v1"}, {"GET", "/blobs/" + testDigest}, {"HEAD", "/blobs/" + testDigest},
		{"GET", "/tags/list"}, {"GET", "/referrers/" + testDigest}}
	push := [][2]string{{"PUT", "/manifests/v1"}, {"POST", "/blobs/uploads/"}, {"PATCH", "/blobs/uploads/id1"}, {"PUT", "/blobs/uploads/id1"},
		{"GET", "/blobs/uploads/id1"}}
	for _, tc := range []struct {
		name       string
		read, push bool
	}{
		{"team/app", true, true}, {"stem/a", true, false}, {"stem/a/b", true, false},
		{"stem", false, false}, {"stemx/a", false, false}, {"team/app/x", false, false}, {"other", false, false},
	} {
		check := func(reqs [][2]string, allowed bool) {
			for _, r := range reqs {
				a := f.do(r[0], "/v2/"+tc.name+r[1], "")
				if allowed {
					if ecr, _ := f.seen(); a.status >= 300 || len(ecr) != 1 {
						t.Errorf("%s %s%s: %v", r[0], tc.name, r[1], a)
					}
					continue
				}
				if a.status != 403 || (r[0] != "HEAD" && a.ociError() != ociDenied) {
					t.Errorf("%s %s%s: %v, want DENIED", r[0], tc.name, r[1], a)
				}
				f.nothingForwarded(r[0] + " " + tc.name + r[1])
			}
		}
		check(read, tc.read)
		check(push, tc.push)
	}
}

func TestRegistryProxyMount(t *testing.T) {
	f := newRegistryFakes(t)
	for from, mounted := range map[string]bool{"stem/a": true, "other": false, "org/base/stem/a": false} {
		a := f.do("POST", "/v2/team/app/blobs/uploads/?mount="+testDigest+"&from="+from, "")
		ecr, _ := f.seen()
		if a.status != 202 || len(ecr) != 1 {
			t.Fatalf("from %s: %v", from, a)
		}
		q := ecr[0].URL.Query()
		if mounted && (q.Get("mount") != testDigest || q.Get("from") != "org/base/"+from) || !mounted && len(q) != 0 {
			t.Errorf("from %s: forwarded %v", from, q)
		}
	}
	form := "mount=" + testDigest + "&from=org/base/other"
	for _, r := range [][3]string{{"POST", "", ""}, {"PATCH", "id1", "application/x-www-form-urlencoded"}} {
		f.do(r[0], "/v2/team/app/blobs/uploads/"+r[1], form, "Content-Type", "application/x-www-form-urlencoded")
		if ecr, _ := f.seen(); len(ecr) != 1 || ecr[0].Header.Get("Content-Type") != r[2] {
			t.Errorf("%s of a form: forwarded %v, want Content-Type %q", r[0], ecr, r[2])
		}
	}
}

// Over HTTP/2 all uploads would share one TCP connection.
func TestRegistryProxyUploadsHaveTheirOwnConnections(t *testing.T) {
	f := newRegistryFakes(t)
	for range 2 {
		body, done := f.openPatch("team/app")
		io.WriteString(body, "hello")
		defer func() {
			body.Close()
			if a := await(t, "answer", done); a.status != 201 {
				t.Errorf("%v", a)
			}
		}()
	}
	if ecr := f.awaitECR(2); len(ecr) != 2 || ecr[0].ProtoMajor != 1 || ecr[0].RemoteAddr == ecr[1].RemoteAddr {
		t.Errorf("not on two HTTP/1 connections: %v", ecr)
	}
}

// noCredentials fails if any form of the token, or the presigned URL, is
// in what the client was shown.
func noCredentials(t *testing.T, what, shown string) {
	t.Helper()
	for _, v := range []string{testRegistryToken, "AWS:" + testRegistryToken} {
		b := []byte(v)
		js, _ := json.Marshal(v)
		for _, form := range []string{v, strings.Trim(string(js), `"`), base64.RawStdEncoding.EncodeToString(b), base64.RawURLEncoding.EncodeToString(b)} {
			if strings.Contains(shown, form) {
				t.Errorf("%s shows the token: %s", what, shown)
			}
		}
	}
	if strings.Contains(shown, "X-Amz-") || strings.Contains(shown, "presigned") {
		t.Errorf("%s shows the presigned URL: %s", what, shown)
	}
}

func TestRegistryProxyCredentials(t *testing.T) {
	f := newRegistryFakes(t)
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("AWS:"+testRegistryToken))
	mine := []string{"Authorization", "Bearer from-workload", "Cookie", "a=from-workload", "Proxy-Authorization", "Basic from-workload",
		"Proxy-Connection", "from-workload", "Proxy-Other", "from-workload", "X-Forwarded-For", "from-workload", "Range", "bytes=2-4", "Accept", "a/b"}
	for _, r := range [][2]string{{"GET", "blobs/" + testDigest}, {"GET", "manifests/v1"}, {"PUT", "manifests/v1"}, {"PATCH", "blobs/uploads/id1"}} {
		a := f.do(r[0], "/v2/team/app/"+r[1], "", mine...)
		noCredentials(t, r[0]+" "+r[1], a.String())
		ecr, s3 := f.seen()
		if len(ecr) != 1 || !slices.Equal(ecr[0].Header["Authorization"], []string{want}) || ecr[0].Header.Get("Accept") != "a/b" {
			t.Fatalf("%v: registry got %v", r, ecr)
		}
		if strings.HasPrefix(r[1], "blobs/sha") && (len(s3) != 1 || s3[0].Header.Get("Range") != "bytes=2-4") {
			t.Fatalf("%v: storage got %v", r, s3)
		}
		for _, up := range s3 {
			if v, ok := up.Header["Authorization"]; ok {
				t.Errorf("%v: storage got Authorization %q", r, v)
			}
		}
		for _, up := range append(ecr, s3...) {
			for k, vs := range up.Header {
				if k == "Cookie" || strings.HasPrefix(k, "Proxy-") || strings.Contains(strings.Join(vs, " "), "from-workload") {
					t.Errorf("%v: %s got %s: %q", r, up.Host, k, vs)
				}
			}
		}
	}
}

// Upstreams that repeat what they were sent, in every place they can.
func TestRegistryProxyRedactsUpstreamErrors(t *testing.T) {
	f := newRegistryFakes(t)
	auth := base64.StdEncoding.EncodeToString([]byte("AWS:" + testRegistryToken))
	raw, _ := json.Marshal(testRegistryToken)
	escaped := strings.ReplaceAll(string(raw), "3", `\u0033`)
	for name, body := range map[string]string{
		"json":    `{"errors":[{"code":"DENIED","message":"no: ` + auth + ` workload-secret","detail":"` + auth + `"}]}`,
		"escaped": `{"errors":[{"code":"DENIED","message":` + escaped + `}]}`,
		"text":    "denied " + testRegistryToken + " " + auth,
	} {
		echo := func(status int) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				for _, k := range []string{"Content-Type", "Docker-Content-Digest", "Etag", "X-Echo", "Www-Authenticate"} {
					w.Header().Set(k, testRegistryToken+" "+auth)
				}
				w.WriteHeader(status)
				io.WriteString(w, body)
			}
		}
		f.handleS3(echo(500))
		for _, status := range []int{400, 401, 403, 404, 429, 500, 503} {
			f.handleECR(echo(status))
			a := f.do("GET", "/v2/team/app/manifests/v1", "")
			noCredentials(t, name, a.String())
			if strings.Contains(a.body, "workload-secret") {
				t.Errorf("%s: body not redacted: %s", name, a.body)
			}
			if wantStatus := map[bool]int{true: 503, false: status}[status == 401]; a.status != wantStatus || a.ociError() == "" {
				t.Errorf("%s %d: %v", name, status, a)
			}
		}
		f.handleECR(f.serveECR)
		a := f.do("GET", "/v2/team/app/blobs/"+testDigest, "")
		noCredentials(t, name+" from storage", a.String())
		if a.status != 500 || a.ociError() != ociUnavailable {
			t.Errorf("%s from storage: %v", name, a)
		}
	}
	for _, tr := range []*http.Transport{f.proxy.ecr, f.proxy.s3} {
		tr.CloseIdleConnections()
		tr.DialContext = func(context.Context, string, string) (net.Conn, error) {
			return nil, fmt.Errorf("dial with %s %s", testRegistryToken, auth)
		}
	}
	a := f.do("GET", "/v2/team/app/manifests/v1", "")
	noCredentials(t, "dial error", a.String())
	if a.status != 502 || a.ociError() != ociUnavailable {
		t.Errorf("dial error: %v", a)
	}
}

// A workload secret that is part of the token must not hide it.
func TestRegistryProxyRedactsTokenFirst(t *testing.T) {
	f := newRegistryFakes(t)
	f.proxy.red.Set(map[string]string{"W": "value&with"})
	f.handleECR(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		io.WriteString(w, `{"errors":[{"code":"X","message":"`+testRegistryToken+`"}]}`)
	})
	if a := f.do("GET", "/v2/team/app/manifests/v1", ""); strings.Contains(a.body, "tok3n") || strings.Contains(a.body, "chars==") {
		t.Errorf("part of the token shown: %v", a)
	}
}

func TestRegistryProxyRedactsURLSafeForms(t *testing.T) {
	f := newRegistryFakes(t)
	s := testRegistryScope()
	s.token = "tok3n???>>>~~~x" // its base64 has + or /, and padding
	f.setScope(s)
	for _, v := range []string{s.token, "AWS:" + s.token} {
		form := base64.RawURLEncoding.EncodeToString([]byte(v))
		if form == base64.RawStdEncoding.EncodeToString([]byte(v)) {
			t.Fatalf("%q does not tell the alphabets apart", v)
		}
		f.handleECR(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(400)
			io.WriteString(w, `{"errors":[{"code":"X","message":"`+form+`"}]}`)
		})
		if a := f.do("GET", "/v2/team/app/manifests/v1", ""); strings.Contains(a.body, form) {
			t.Errorf("shown: %v", a)
		}
	}
}

func TestRegistryProxyRequestHeaders(t *testing.T) {
	f := newRegistryFakes(t)
	send := []string{"Accept", "a/b", "Content-Type", "c/d", "Content-Range", "0-4", "Range", "bytes=0-1", "User-Agent", "client/1"}
	f.do("GET", "/v2/team/app/blobs/"+testDigest, "", send...)
	ecr, s3 := f.seen()
	if len(ecr) != 1 || len(s3) != 1 {
		t.Fatalf("%d requests to the registry and %d to storage", len(ecr), len(s3))
	}
	for i := 0; i < len(send); i += 2 {
		if got := ecr[0].Header.Get(send[i]); got != send[i+1] {
			t.Errorf("registry got %s %q", send[i], got)
		}
	}
	if h := s3[0].Header; h.Get("User-Agent") != "client/1" || h.Get("Range") != "bytes=0-1" || len(h) != 2 {
		t.Errorf("storage got %v", h)
	}
	f.do("GET", "/v2/team/app/manifests/v1", "", "User-Agent", "") // else the client sends its own
	ecr, _ = f.seen()
	for _, k := range []string{"User-Agent", "Accept-Encoding"} {
		if v := ecr[0].Header.Get(k); v != "" {
			t.Errorf("%s %q added", k, v)
		}
	}
}

func TestRegistryProxyResponseHeaders(t *testing.T) {
	f := newRegistryFakes(t)
	pass := http.Header{"Content-Type": {"a/b"}, "Docker-Content-Digest": {testDigest}, "Docker-Distribution-Api-Version": {"registry/2.0"},
		"Etag": {`"e"`}, "Oci-Subject": {testDigest}, "Oci-Filters-Applied": {"artifactType"}, "Accept-Ranges": {"bytes"},
		"Link": {`</v2/org/base/team/app/tags/list?last=b%2F&n=2>; rel="next"`}}
	drop := []string{"Set-Cookie", "Www-Authenticate", "X-Amz-Request-Id", "Server", "Trailer-X"}
	f.handleECR(func(w http.ResponseWriter, r *http.Request) {
		for k, v := range pass {
			w.Header()[k] = v
		}
		for _, k := range drop {
			w.Header().Set(k, "x")
		}
		io.WriteString(w, "{}")
	})
	a := f.do("GET", "/v2/team/app/tags/list", "")
	for k, v := range pass {
		want := strings.Replace(v[0], "/org/base", "", 1)
		if got := a.header.Get(k); got != want {
			t.Errorf("%s: %q, want %q", k, got, want)
		}
	}
	for k := range a.header {
		if pass[k] == nil && k != "Content-Length" && k != "Date" {
			t.Errorf("passed on %s", k)
		}
	}
	pass["Link"] = []string{`<https://other.example.com/v2/x>; rel="next"`}
	if a := f.do("GET", "/v2/team/app/tags/list", ""); a.status != 200 || a.header["Link"] != nil {
		t.Errorf("foreign Link: %v", a)
	}
	pass["Link"] = []string{`</v2/org/base/team/app/tags/list?last=` + testRegistryToken + `>; rel="next"`}
	pass["Etag"] = []string{testRegistryToken}
	a = f.do("GET", "/v2/team/app/tags/list", "")
	noCredentials(t, "a 2xx header", a.String())
	if a.status != 200 || a.header["Link"] != nil {
		t.Errorf("Link with the token: %v", a)
	}
}

func TestRegistryProxyUploads(t *testing.T) {
	const query = "_state=a%2Fb+c%3d&x=%20;&x="
	for name, base := range map[string]string{"relative": "", "absolute": "https://" + testRegistryHost} {
		t.Run(name, func(t *testing.T) {
			f := newRegistryFakes(t)
			f.handleECR(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				status := 201 // to a PATCH too, as ECR does
				loc := "/v2/org/base/team/app/blobs/uploads/id1?" + query
				switch r.Method {
				case "POST":
					status = 202
				case "PATCH":
					if string(b) != "hello" || r.ContentLength != 5 || r.URL.RawQuery != query {
						t.Errorf("PATCH %q %d %s", b, r.ContentLength, r.RequestURI)
					}
				case "PUT":
					if len(b) != 0 || r.URL.RawQuery != query+"&digest="+testDigest {
						t.Errorf("PUT %q %s", b, r.RequestURI)
					}
					loc = "/v2/org/base/team/app/blobs/" + testDigest
				}
				w.Header().Set("Location", base+loc)
				w.Header().Set("Docker-Upload-UUID", "id1")
				w.Header().Set("Range", "0-4")
				w.WriteHeader(status)
			})
			const want = "/v2/team/app/blobs/uploads/id1?" + query
			a := f.do("POST", "/v2/team/app/blobs/uploads/", "")
			if a.status != 202 || a.header.Get("Location") != want || a.header.Get("Docker-Upload-UUID") != "id1" {
				t.Fatalf("POST: %v", a)
			}
			a = f.do("PATCH", a.header.Get("Location"), "hello")
			if a.status != 201 || a.header.Get("Location") != want || a.header.Get("Range") != "0-4" {
				t.Fatalf("PATCH: %v", a)
			}
			a = f.do("PUT", a.header.Get("Location")+"&digest="+testDigest, "")
			if a.status != 201 || a.header.Get("Location") != "/v2/team/app/blobs/"+testDigest {
				t.Fatalf("PUT: %v", a)
			}
		})
	}
	f := newRegistryFakes(t)
	for _, loc := range []string{"https://other.example.com/v2/org/base/team/app/blobs/uploads/id1", "/v2/other/team/app/blobs/uploads/id1",
		"/v2/org/base/team/app/blobs/uploads/id1?s=" + testRegistryToken} {
		f.handleECR(answerWith(202, "Location", loc))
		if a := f.do("POST", "/v2/team/app/blobs/uploads/", ""); a.status != 502 || a.ociError() == "" || a.header["Location"] != nil {
			t.Errorf("Location %s: %v", loc, a)
		}
	}
}

func TestRegistryProxyBlobs(t *testing.T) {
	f := newRegistryFakes(t)
	const blob = "/v2/stem/a/blobs/"
	f.handleS3(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != testPresigned || r.Host != testBucketHost {
			t.Errorf("storage got %s %s", r.Host, r.RequestURI)
		}
		w.Header().Set("X-Amz-Id-2", "x")
		w.Header().Set("Docker-Content-Digest", "forged")
		f.serveS3(w, r)
	})
	a := f.do("GET", blob+testDigest, "", "Range", "bytes=2-5")
	if a.status != 206 || a.body != "2345" || a.header.Get("Content-Range") != "bytes 2-5/10" || a.header.Get("Docker-Content-Digest") != testDigest {
		t.Errorf("ranged: %v", a)
	}
	noCredentials(t, "blob", a.String())
	if a := f.do("GET", blob+testDigest, ""); a.status != 200 || a.body != "0123456789" || a.header.Get("X-Amz-Id-2") != "" {
		t.Errorf("whole: %v", a)
	}
	if a := f.do("HEAD", blob+testDigest, ""); a.status != 200 || a.header.Get("Content-Length") != "10" {
		t.Errorf("HEAD: %v", a)
	}
	if a := f.do("GET", blob+testDigest, "", "Range", "bytes=90-"); a.status != 416 {
		t.Errorf("range past the end: %v", a)
	}
	f.seen()

	refused := func(what string, a registryAnswer, wantS3 int) {
		t.Helper()
		_, s3 := f.seen()
		if a.status != 502 || a.ociError() != ociUnavailable || a.header["Location"] != nil || len(s3) != wantS3 {
			t.Errorf("%s: %v, %d requests to storage", what, a, len(s3))
		}
	}
	for _, to := range badBlobTargets {
		f.handleECR(answerWith(307, "Location", to))
		refused("redirect to "+to, f.do("GET", blob+testDigest, ""), 0)
	}
	const good = "https://" + testBucketHost + "/layer"
	f.handleECR(answerWith(307, "Location", good))
	refused("manifest redirect", f.do("GET", "/v2/stem/a/manifests/v1", ""), 0)
	f.handleS3(answerWith(307, "Location", good+"?again"))
	refused("second redirect", f.do("GET", blob+testDigest, ""), 1)
	for status, want := range map[int]int{404: 404, 416: 416, 500: 500, 503: 503, 400: 502, 403: 502} {
		f.handleS3(answerWith(status))
		if a := f.do("GET", blob+testDigest, ""); a.status != want {
			t.Errorf("storage %d: %v", status, a)
		}
	}
	// The redirect came without a digest: storage's is not shown instead.
	f.handleS3(answerWith(200, "Docker-Content-Digest", "forged"))
	if a := f.do("GET", blob+testDigest, ""); a.status != 200 || a.header["Docker-Content-Digest"] != nil {
		t.Errorf("storage's digest: %v", a)
	}
	f.handleECR(answerWith(200, "Location", good+"?"+testPresigned))
	if a := f.do("GET", blob+testDigest, ""); a.status != 200 || a.header["Location"] != nil {
		t.Errorf("200 with a Location: %v", a)
	}
}

func TestRegistryProxyTruncatedBlob(t *testing.T) {
	f := newRegistryFakes(t)
	f.handleS3(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "begin")
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	if a, err := f.send("GET", "/v2/team/app/blobs/"+testDigest, nil); a.status != 200 || err == nil {
		t.Errorf("%v, %v; want a 200 that does not end cleanly", a, err)
	}
}

func TestRegistryProxyStorageHasItsOwnTransport(t *testing.T) {
	f := newRegistryFakes(t)
	var mu sync.Mutex
	dialled := map[string][]string{}
	for name, tr := range map[string]*http.Transport{"registry": f.proxy.ecr, "storage": f.proxy.s3} {
		dial := tr.DialContext
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			mu.Lock()
			dialled[name] = append(dialled[name], addr)
			mu.Unlock()
			return dial(ctx, network, addr)
		}
	}
	if a := f.do("GET", "/v2/team/app/blobs/"+testDigest, ""); a.status != 200 {
		t.Fatalf("%v", a)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(dialled["registry"], []string{testRegistryHost + ":443"}) || !slices.Equal(dialled["storage"], []string{testBucketHost + ":443"}) {
		t.Errorf("dialled %v", dialled)
	}
}

func TestRegistryProxyUpstreamUnauthorized(t *testing.T) {
	f := newRegistryFakes(t)
	var told []int
	var mu sync.Mutex
	f.proxy.onUnauthorized = func(rev int) {
		mu.Lock()
		defer mu.Unlock()
		told = append(told, rev)
	}
	f.handleECR(answerWith(401, "Www-Authenticate", `Basic realm="https://registry.example.com/"`))
	try := func() {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				a := f.do("GET", "/v2/team/app/manifests/v1", "")
				if a.status != 503 || a.header.Get("Retry-After") == "" || a.ociError() != ociUnavailable || a.header["Www-Authenticate"] != nil {
					t.Errorf("401 passed on as %v", a)
				}
			})
		}
		wg.Wait()
	}
	try()
	if ecr, _ := f.seen(); len(ecr) != 4 {
		t.Errorf("%d requests upstream, want 4 without a retry", len(ecr))
	}
	s := testRegistryScope()
	s.token = "renewed-token"
	f.setScope(s)
	try()
	s.revision = 2
	f.setScope(s)
	try()
	if !slices.Equal(told, []int{1, 1, 2}) {
		t.Errorf("told of %v, want each scope set once", told)
	}
}

// A late 401 to a replaced token is no news, and does not hide the next.
func TestRegistryProxyStaleUnauthorized(t *testing.T) {
	for _, revision := range []int{1, 2} {
		s := testRegistryScope()
		p := scopedRegistryProxy(t, s)
		var told []int
		p.onUnauthorized = func(rev int) { told = append(told, rev) }
		old := p.current()
		s.revision, s.token = revision, "renewed-token"
		if err := p.setScope(s); err != nil {
			t.Fatal(err)
		}
		p.unauthorized(old)
		if len(told) != 0 {
			t.Errorf("revision %d: told of a replaced scope's token", revision)
		}
		p.unauthorized(p.current())
		p.unauthorized(p.current())
		p.unauthorized(old)
		if !slices.Equal(told, []int{revision}) {
			t.Errorf("revision %d: told %v, want once", revision, told)
		}
		s.revision = 0
		if err := p.setScope(s); err == nil {
			t.Error("an older revision accepted")
		}
		if p.unauthorized(p.current()); len(told) != 1 {
			t.Errorf("revision %d: told %v, again after a refused scope", revision, told)
		}
	}
}

// ECR refuses a blob HEAD without push rights; that is not a missing blob.
func TestRegistryProxyForbiddenHead(t *testing.T) {
	f := newRegistryFakes(t)
	f.handleECR(answerWith(403))
	if a := f.do("HEAD", "/v2/stem/a/blobs/"+testDigest, ""); a.status != 403 || a.header.Get("Content-Type") != "application/json" {
		t.Errorf("HEAD: %v", a)
	}
	if a := f.do("GET", "/v2/stem/a/blobs/"+testDigest, ""); a.status != 403 || a.ociError() != ociDenied {
		t.Errorf("GET: %v", a)
	}
}

func TestRegistryProxyReadiness(t *testing.T) {
	f := newRegistryFakes(t)
	check := func(what string, p *registryProxy, ready bool, status string) {
		t.Helper()
		f.proxy.mu.Lock()
		f.proxy.scope = p.scope
		f.proxy.mu.Unlock()
		if a := f.do("GET", registryStatusPath, ""); a.status != 200 || a.body != status {
			t.Errorf("%s: status %v, want %s", what, a, status)
		}
		for _, method := range []string{"GET", "HEAD"} {
			if a := f.do(method, "/v2/", ""); a.status != 200 || a.header["Www-Authenticate"] != nil || a.header.Get("Docker-Distribution-Api-Version") != "registry/2.0" {
				t.Errorf("%s: ping %v", what, a)
			}
		}
		f.nothingForwarded(what)
		if ready {
			if a := f.do("GET", "/v2/team/app/manifests/v1", ""); a.status != 200 {
				t.Errorf("%s: %v", what, a)
			}
			f.seen()
			return
		}
		for _, r := range [][2]string{{"GET", "/v2/team/app/manifests/v1"}, {"PUT", "/v2/other/manifests/v1"}, {"DELETE", "/v2/team/app/manifests/v1"}, {"GET", "/v2/_catalog"}} {
			if a := f.do(r[0], r[1], ""); a.status != 503 || a.ociError() != ociUnavailable || a.header.Get("Retry-After") == "" {
				t.Errorf("%s: %v %v", what, r, a)
			}
		}
		f.nothingForwarded(what)
	}
	scoped := func(left time.Duration) *registryProxy {
		s := testRegistryScope()
		s.revision, s.expiresAt = 7, time.Now().Add(left)
		return scopedRegistryProxy(t, s)
	}
	lists := `"read":["stem/*","team/app"],"push":["team/app"]}`
	check("no scope", newRegistryProxy(NewRedactor(nil)), false, `{"revision":0,"ready":false,"read":[],"push":[]}`)
	check("6 minutes left", scoped(6*time.Minute), true, `{"revision":7,"ready":true,`+lists)
	check("4 minutes left", scoped(4*time.Minute), false, `{"revision":7,"ready":false,`+lists)
	if a := f.do("POST", registryStatusPath, ""); a.status != 405 {
		t.Errorf("POST status: %v", a)
	}
}

func TestRegistryProxySetScope(t *testing.T) {
	f := newRegistryFakes(t)
	s := testRegistryScope()
	s.revision = 3
	f.setScope(s)
	s.revision = 2
	bad := testRegistryScope()
	bad.revision, bad.host = 4, ""
	for _, s := range []registryScope{s, bad} {
		if err := f.proxy.setScope(s); err == nil {
			t.Errorf("revision %d accepted", s.revision)
		}
	}
	if got := f.proxy.current().revision; got != 3 {
		t.Errorf("revision %d after refused scopes", got)
	}
	// A renewed token comes with the same revision.
	s = testRegistryScope()
	s.revision, s.token = 3, "renewed-token"
	f.setScope(s)
	f.do("GET", "/v2/team/app/manifests/v1", "")
	ecr, _ := f.seen()
	if _, pass, _ := ecr[0].BasicAuth(); pass != "renewed-token" {
		t.Errorf("password %q", pass)
	}
}

func TestRegistryProxyCopiesScopeLists(t *testing.T) {
	s := testRegistryScope()
	p := scopedRegistryProxy(t, s)
	s.read[0], s.push[0] = "other", "other"
	if p.current().allows("other", registryRead) || p.current().allows("other", registryPush) {
		t.Error("the caller's list is the scope's")
	}
}

// openPatch starts an upload whose body stays open; done gets the answer.
func (f *registryFakes) openPatch(name string) (body *io.PipeWriter, done chan registryAnswer) {
	pr, pw := io.Pipe()
	f.t.Cleanup(func() { pw.Close() })
	done = make(chan registryAnswer, 1)
	go func() {
		a, err := f.send("PATCH", "/v2/"+name+"/blobs/uploads/id1", pr)
		if err != nil {
			a.body = err.Error()
		}
		done <- a
	}()
	return pw, done
}

func await[T any](t *testing.T, what string, c <-chan T) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(20 * time.Second):
		t.Fatalf("timed out: %s", what)
		panic("unreachable")
	}
}

func TestRegistryProxyRescope(t *testing.T) {
	f := newRegistryFakes(t)
	s := testRegistryScope()
	s.push = []string{"team/app", "team/old"}
	s.read = append(s.read, "team/old")
	f.setScope(s)

	arrived := make(chan string, 4)
	gone := make(chan string, 4)
	f.handleECR(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/manifests/slow") {
			w.WriteHeader(200)
			io.WriteString(w, "begin")
			w.(http.Flusher).Flush()
			arrived <- r.URL.Path
			<-r.Context().Done()
			gone <- r.URL.Path
			panic(http.ErrAbortHandler)
		}
		io.ReadFull(r.Body, make([]byte, 5))
		arrived <- r.URL.Path
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			gone <- r.URL.Path
			return
		}
		w.WriteHeader(201)
	})
	keepBody, kept := f.openPatch("team/app")
	io.WriteString(keepBody, "hello")
	await(t, "kept upload", arrived)
	oldBody, old := f.openPatch("team/old")
	io.WriteString(oldBody, "hello")
	await(t, "refused upload", arrived)
	pull, err := http.Get(f.url + "/v2/team/old/manifests/slow")
	if err != nil {
		t.Fatal(err)
	}
	defer pull.Body.Close()
	await(t, "refused pull", arrived)

	s = testRegistryScope()
	s.revision = 2
	f.setScope(s)
	if a := await(t, "the refused upload's answer", old); a.status != 403 || a.ociError() != ociDenied {
		t.Errorf("refused upload: %v", a)
	}
	for range 2 {
		if path := await(t, "upstream cancelled", gone); !strings.Contains(path, "/team/old/") {
			t.Errorf("cancelled %s", path)
		}
	}
	if b, err := io.ReadAll(pull.Body); err == nil {
		t.Errorf("the refused pull ended cleanly with %q", b)
	}
	// The next step of the refused upload is judged by the new scope.
	f.seen()
	if a := f.do("PUT", "/v2/team/old/blobs/uploads/id1?digest="+testDigest, ""); a.status != 403 {
		t.Errorf("next step: %v", a)
	}
	f.nothingForwarded("next step")

	io.WriteString(keepBody, " world")
	keepBody.Close()
	if a := await(t, "the kept upload's answer", kept); a.status != 201 {
		t.Errorf("kept upload: %v", a)
	}
	if n := f.inflight(); n != 0 {
		t.Errorf("%d requests still in flight", n)
	}
}

// abortedWriter calls begin once, as the handler begins its answer, and end
// before it sets a read deadline.
type abortedWriter struct {
	http.ResponseWriter
	begin, end func()
}

func (a *abortedWriter) Unwrap() http.ResponseWriter { return a.ResponseWriter }

func (a *abortedWriter) Header() http.Header {
	if begin := a.begin; begin != nil {
		a.begin = nil
		begin()
	}
	return a.ResponseWriter.Header()
}

func (a *abortedWriter) SetReadDeadline(t time.Time) error {
	a.end()
	return http.NewResponseController(a.ResponseWriter).SetReadDeadline(t)
}

// An abort finds the request body unread, and the body ends before the read
// deadline is set: that ends the context of every later request on the
// connection. Without an abort the connection is kept.
func TestRegistryProxyAbortAsTheBodyEnds(t *testing.T) {
	f := newRegistryFakes(t)
	for _, tc := range []struct {
		what     string
		upstream int // 0: aborted before it answers
		location string
		cause    error
		status   int
	}{
		{"no answer, re-scoped", 0, "", errRegistryRescoped, 403},
		{"no answer, stalled", 0, "", errRegistryStalled, 504},
		{"401", 401, "", errRegistryRescoped, 503},
		{"error passed on", 413, "", errRegistryRescoped, 413},
		{"refused redirect", 302, "", errRegistryRescoped, 502},
		{"refused Location", 202, "https://other.example.com/", errRegistryRescoped, 502},
		{"streamed 2xx", 202, "", errRegistryRescoped, 202},
	} {
		f.handleECR(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "GET" {
				return
			}
			io.ReadFull(r.Body, make([]byte, 5)) // the transport now waits for the rest
			if tc.location != "" {
				w.Header().Set("Location", tc.location)
			}
			answerEarly(tc.upstream)(w, r)
		})
		for _, abort := range []bool{true, false} {
			if !abort && tc.upstream == 0 {
				continue
			}
			t.Run(fmt.Sprintf("%s/abort=%v", tc.what, abort), func(t *testing.T) {
				var c net.Conn // the client's
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.NewResponseController(w).EnableFullDuplex()
					r = trackBody(r)
					aw := &abortedWriter{ResponseWriter: w}
					fl, _ := f.proxy.admit(aw, r, registryRoute{name: "team/app"}, registryPush, "")
					defer fl.finish()
					if r.Method == "PATCH" {
						aw.end = func() {
							io.WriteString(c, "world")
							io.Copy(io.Discard, r.Body)
							if bodyUnread(r) {
								t.Error("the body did not end")
							}
						}
						aw.begin = aw.end
						if abort {
							aw.begin = func() { fl.abort(tc.cause) }
						}
						if tc.upstream == 0 {
							aw.Header()
						}
					}
					fl.forward(aw, "")
				}))
				defer srv.Close()
				c = dialRegistry(t, srv.Listener.Addr().String())
				defer c.Close()
				br := bufio.NewReader(c)
				send := func(req string) *http.Response {
					t.Helper()
					io.WriteString(c, req)
					res, err := http.ReadResponse(br, nil)
					if err != nil {
						t.Fatal(err)
					}
					io.Copy(io.Discard, res.Body)
					return res
				}
				if res := send("PATCH / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nhello"); res.StatusCode != tc.status || res.Close != abort {
					t.Fatalf("%d, close %v", res.StatusCode, res.Close)
				}
				if !abort {
					if res := send("GET / HTTP/1.1\r\nHost: x\r\n\r\n"); res.StatusCode != 200 {
						t.Errorf("next on the connection: %d", res.StatusCode)
					}
				}
			})
		}
	}
}

func TestRegistryProxyRevoke(t *testing.T) {
	f := newRegistryFakes(t)
	body, done := f.openPatch("team/app")
	io.WriteString(body, "hello")
	if ecr := f.awaitECR(1); len(ecr) != 1 {
		t.Fatal("the upload did not reach the registry")
	}
	f.setScope(revokedRegistryScope())
	if a := await(t, "the upload's answer", done); a.status != 403 || a.ociError() != ociDenied {
		t.Errorf("upload in flight: %v", a)
	}
	expired := revokedRegistryScope()
	expired.expiresAt = time.Now().Add(-time.Hour)
	for _, s := range []registryScope{revokedRegistryScope(), expired} {
		f.setScope(s)
		for _, r := range [][2]string{{"GET", "manifests/v1"}, {"PUT", "manifests/v1"}, {"GET", "blobs/" + testDigest}, {"POST", "blobs/uploads/"}} {
			if a := f.do(r[0], "/v2/team/app/"+r[1], ""); a.status != 403 || a.ociError() != ociDenied {
				t.Errorf("%v: %v", r, a)
			}
		}
		if a := f.do("GET", "/v2/", ""); a.status != 200 {
			t.Errorf("ping: %v", a)
		}
		if a := f.do("GET", registryStatusPath, ""); a.body != `{"revision":2,"ready":true,"read":[],"push":[]}` {
			t.Errorf("status: %v", a)
		}
	}
	f.nothingForwarded("after revoking")
}

// deadlineWriter records the write deadline a flight leaves behind.
type deadlineWriter struct {
	*httptest.ResponseRecorder
	write time.Time
}

func (d *deadlineWriter) SetWriteDeadline(t time.Time) error { d.write = t; return nil }
func (d *deadlineWriter) SetReadDeadline(time.Time) error    { return nil }

func TestRegistryFlightWriteDeadline(t *testing.T) {
	flight := func() (*deadlineWriter, *registryFlight) {
		p := scopedRegistryProxy(t, testRegistryScope())
		w := &deadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		f, _ := p.admit(w, httptest.NewRequest("GET", "/", nil), registryRoute{name: "team/app"}, registryRead, "")
		return w, f
	}
	answer := func() *http.Response {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("x"))}
	}
	for _, complete := range []bool{true, false} {
		w, f := flight()
		if complete {
			f.stream(w, answer(), nil)
		} else {
			f.start()
		}
		f.abort(errRegistryRescoped)
		f.finish()
		if w.write.IsZero() != complete {
			t.Errorf("complete %v: write deadline left at %v", complete, w.write)
		}
		f.abort(errRegistryStalled)
		if w.write.IsZero() != complete {
			t.Errorf("complete %v: an abort after the end set %v", complete, w.write)
		}
	}
	w, f := flight()
	defer f.finish()
	f.abort(errRegistryRescoped)
	f.stream(w, answer(), nil)
	if w.Code != 403 || !w.write.IsZero() {
		t.Errorf("aborted before the start: %d, write deadline %v", w.Code, w.write)
	}
}

// inflight waits for the handlers of answered requests to return.
func (f *registryFakes) inflight() int {
	n := 0
	for range 200 {
		f.proxy.mu.Lock()
		n = len(f.proxy.inflight)
		f.proxy.mu.Unlock()
		if n == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return n
}

// A flight is also judged by the source of its mount and by where its
// names point.
func TestRegistryFlightAllowedBy(t *testing.T) {
	base := testRegistryScope()
	fl := &registryFlight{scope: &base, route: registryRoute{name: "team/app"}, action: registryPush, from: "stem/a"}
	for what, tc := range map[string]struct {
		change func(*registryScope)
		want   bool
	}{
		"token":  {func(s *registryScope) { s.token = "x" }, true},
		"mount":  {func(s *registryScope) { s.read = []string{"team/app"} }, false},
		"push":   {func(s *registryScope) { s.push = nil }, false},
		"host":   {func(s *registryScope) { s.host = "other.example.com" }, false},
		"prefix": {func(s *registryScope) { s.repoPrefix = "org/other" }, false},
	} {
		s := testRegistryScope()
		tc.change(&s)
		if got := fl.allowedBy(&s); got != tc.want {
			t.Errorf("%s changed: allowed %v", what, got)
		}
	}
}

func TestRegistryProxyStall(t *testing.T) {
	f := newRegistryFakes(t)
	f.proxy.stall = 300 * time.Millisecond
	truncated := func(t *testing.T) registryAnswer {
		t.Helper()
		done := make(chan registryAnswer, 1)
		go func() {
			a, err := f.send("GET", "/v2/team/app/blobs/"+testDigest, nil)
			if err == nil {
				t.Error("a truncated blob ended cleanly")
			}
			done <- a
		}()
		return await(t, "body", done)
	}

	t.Run("client stops sending", func(t *testing.T) {
		body, done := f.openPatch("team/app")
		io.WriteString(body, "hello")
		if a := await(t, "answer", done); a.status != 504 || a.ociError() != ociUnavailable {
			t.Errorf("%v", a)
		}
	})
	t.Run("upstream stops reading", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		f.handleECR(func(w http.ResponseWriter, r *http.Request) { <-release })
		body, done := f.openPatch("team/app")
		go io.Copy(body, neverEnding{})
		if a := await(t, "answer", done); a.status != 504 {
			t.Errorf("%v", a)
		}
	})
	t.Run("upstream stops sending", func(t *testing.T) {
		f.handleECR(f.serveECR)
		f.handleS3(func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, "begin")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			panic(http.ErrAbortHandler)
		})
		if a := truncated(t); a.status != 200 {
			t.Errorf("%v", a)
		}
	})
	t.Run("client stops reading", func(t *testing.T) {
		gone := make(chan struct{})
		f.handleS3(func(w http.ResponseWriter, r *http.Request) {
			defer close(gone)
			io.Copy(w, neverEnding{})
		})
		res, err := http.Get(f.url + "/v2/team/app/blobs/" + testDigest)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		await(t, "upstream cut off", gone)
		if n := f.inflight(); n != 0 {
			t.Errorf("%d in flight with the client still connected", n)
		}
	})
	t.Run("storage sends a header only", func(t *testing.T) {
		f.handleS3(func(w http.ResponseWriter, r *http.Request) {
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			panic(http.ErrAbortHandler)
		})
		truncated(t)
	})
	t.Run("error body", func(t *testing.T) {
		for status, h := range map[int]http.HandlerFunc{
			504: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(500)
				io.WriteString(w, "begin")
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				panic(http.ErrAbortHandler)
			},
			500: func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500); io.Copy(w, neverEnding{}) },
		} {
			f.handleECR(h)
			done := make(chan registryAnswer, 1)
			go func() { done <- f.do("GET", "/v2/team/app/manifests/v1", "") }()
			if a := await(t, "a stalled or endless error body", done); a.status != status {
				t.Errorf("%v, want %d", a, status)
			}
		}
	})
	t.Run("a slow answer to a finished body is not a stall", func(t *testing.T) {
		f.handleECR(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			time.Sleep(3 * f.proxy.stall)
			w.WriteHeader(201)
		})
		if a := f.do("PUT", "/v2/team/app/blobs/uploads/id1?digest="+testDigest, "hello"); a.status != 201 {
			t.Errorf("%v", a)
		}
	})
	t.Run("a slow body is not a stalled one", func(t *testing.T) {
		f.handleECR(f.serveECR)
		body, done := f.openPatch("team/app")
		for range 8 {
			io.WriteString(body, "x")
			time.Sleep(f.proxy.stall / 4)
		}
		body.Close()
		if a := await(t, "answer", done); a.status != 201 {
			t.Errorf("%v", a)
		}
	})
	if n := f.inflight(); n != 0 {
		t.Errorf("%d requests still in flight", n)
	}
}

type neverEnding struct{}

func (neverEnding) Read(p []byte) (int, error) { return len(p), nil }

// answerEarly answers with the body unread, which net/http would otherwise
// read first.
func answerEarly(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		http.NewResponseController(w).EnableFullDuplex()
		w.WriteHeader(status)
	}
}

// The connection outlives a request only when its body was read.
func TestRegistryProxyEarlyAnswer(t *testing.T) {
	f := newRegistryFakes(t)
	f.handleECR(answerEarly(413))
	addr := strings.TrimPrefix(f.url, "http://")
	for _, name := range []string{"team/app", "other"} {
		for _, chunked := range []bool{false, true} {
			post, get, err := postThenGet(t, addr, "/v2/"+name+"/blobs/uploads/", 1<<20, 5, chunked)
			if want := map[string]int{"team/app": 413, "other": 403}[name]; post.StatusCode != want || !post.Close {
				t.Errorf("%s (chunked %v): %d, close %v, next %v %v", name, chunked, post.StatusCode, post.Close, get, err)
			}
		}
	}
	f.handleECR(answerEarly(202))
	if post, get, err := postThenGet(t, addr, "/v2/team/app/blobs/uploads/", 1<<20, 5, false); post.StatusCode != 202 || !post.Close {
		t.Errorf("early 202: %d, close %v, next %v %v", post.StatusCode, post.Close, get, err)
	}
	f.handleECR(f.serveECR)
	if post, get, err := postThenGet(t, addr, "/v2/team/app/blobs/uploads/", 1<<20, 1<<20, false); post.StatusCode != 202 || post.Close || err != nil || get.StatusCode != 404 {
		t.Errorf("read in full: %d, close %v, next %v %v", post.StatusCode, post.Close, get, err)
	}
}

// lateConn sends on reading as each read begins, and returns late from those
// that fail.
type lateConn struct {
	net.Conn
	reading chan<- struct{}
}

func (c lateConn) Read(p []byte) (int, error) {
	c.reading <- struct{}{}
	n, err := c.Conn.Read(p)
	if err != nil {
		time.Sleep(100 * time.Millisecond)
	}
	return n, err
}

// lateBody returns late from the reads that fail.
type lateBody struct{ io.ReadCloser }

func (b lateBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		time.Sleep(200 * time.Millisecond)
	}
	return n, err
}

type lateListener struct {
	net.Listener
	reading chan<- struct{}
}

func (l lateListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	return lateConn{c, l.reading}, err
}

// The client neither sends the rest nor closes. The registry answers while
// the transport's read of the rest is pending. That read ends only after the
// handler, when net/http waits for it and then clears the read deadline; and
// the transport learns of it later still, or it might close the body first.
func TestRegistryProxyEarlyAnswerCloses(t *testing.T) {
	f := newRegistryFakes(t)
	reading := make(chan struct{}, 100)
	f.handleECR(func(w http.ResponseWriter, r *http.Request) {
		<-reading
		<-reading
		answerEarly(413)(w, r)
	})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = lateBody{r.Body}
		f.proxy.ServeHTTP(w, r)
	}))
	srv.Listener = lateListener{srv.Listener, reading}
	srv.Start()
	defer srv.Close()
	c := dialRegistry(t, srv.Listener.Addr().String())
	defer c.Close()
	fmt.Fprintf(c, "POST /v2/team/app/blobs/uploads/ HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\nhello")
	if b, err := io.ReadAll(c); err != nil || !strings.HasPrefix(string(b), "HTTP/1.1 413 ") {
		t.Fatalf("connection not closed after %q: %v", b, err)
	}
	if n := f.inflight(); n != 0 {
		t.Fatalf("%d in flight", n)
	}
}

func TestRegistryProxyListen(t *testing.T) {
	f := newRegistryFakes(t)
	addr := reservedAddr(t)
	probe, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "reg") // a socket path must be short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, ".registry.sock")
	if err := f.proxy.listen(addr, sock, os.Getuid(), os.Getgid()); err == nil {
		t.Fatal("listening on a port in use")
	}
	probe.Close()
	if err := os.WriteFile(sock, nil, 0o644); err != nil { // left by an earlier shim
		t.Fatal(err)
	}
	if err := f.proxy.listen(addr, sock, os.Getuid(), os.Getgid()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.proxy.srv.Close() })
	if fi, err := os.Stat(sock); err != nil || fi.Mode().Perm() != 0o600 || fi.Mode().Type() != os.ModeSocket {
		t.Errorf("socket: %v %v", fi.Mode(), err)
	}
	unix := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", sock)
	}}
	defer unix.CloseIdleConnections()
	for name, c := range map[string]*http.Client{"tcp": {}, "unix": {Transport: unix}} {
		for _, path := range []string{registryStatusPath, "/v2/team/app/manifests/v1"} {
			res, err := c.Get("http://" + addr + path)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			res.Body.Close()
			if res.StatusCode != 200 {
				t.Errorf("%s %s: %d", name, path, res.StatusCode)
			}
		}
	}
}

func TestRegistryProxyConcurrencyLimit(t *testing.T) {
	f := newRegistryFakes(t)
	arrived, held := make(chan struct{}, 100), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	defer release() // before the fakes close, which waits for their handlers
	f.handleECR(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-held
	})
	var ok atomic.Int32
	var wg sync.WaitGroup
	for range registryMaxInflight {
		wg.Go(func() {
			if a := f.do("GET", "/v2/team/app/manifests/v1", ""); a.status == 200 {
				ok.Add(1)
			}
		})
	}
	for range registryMaxInflight {
		await(t, "requests in flight", arrived)
	}
	more := make(chan registryAnswer, 1)
	go func() { more <- f.do("GET", "/v2/team/app/manifests/v1", "") }()
	if a := await(t, "one request more refused", more); a.status != 503 || a.ociError() != ociUnavailable || a.header.Get("Retry-After") == "" {
		t.Errorf("one more: %v", a)
	}
	if a := f.do("GET", "/v2/", ""); a.status != 200 {
		t.Errorf("ping: %v", a)
	}
	release()
	wg.Wait()
	if ok.Load() != 64 {
		t.Errorf("%d of 64 served", ok.Load())
	}
	f.inflight()
	if a := f.do("GET", "/v2/team/app/manifests/v1", ""); a.status != 200 {
		t.Errorf("after: %v", a)
	}
}
