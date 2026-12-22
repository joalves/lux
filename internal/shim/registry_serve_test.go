package shim

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

// inShimProcess reports whether the test is in a process of its own, and
// otherwise runs it in one: a whole shim reaps every child of its process.
// There it is root, if only of a user namespace, as a shim is.
func inShimProcess(t *testing.T) bool {
	t.Helper()
	const child = "LUX_TEST_SHIM_PROCESS"
	if os.Getenv(child) != "" {
		return true
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), child+"=1")
	if os.Getuid() != 0 {
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  syscall.CLONE_NEWUSER,
			UidMappings: []syscall.SysProcIDMap{{HostID: os.Getuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{HostID: os.Getgid(), Size: 1}},
		}
	}
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Fatalf("%v\n%s", err, out)
	}
	noCredentials(t, "the shim's own log", string(out))
	return false
}

// runningShim is a whole shim, from its config to its exit record, with
// the runner's side of its socket.
type runningShim struct {
	*Shim
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
	code chan int
}

// startShim runs a shim whose init waits for the file "go". It serves the
// proxy on a free port, not on the fixed one, which the machine may use.
func startShim(t *testing.T, registry bool, setup func(*Shim)) *runningShim {
	t.Helper()
	dir, err := os.MkdirTemp("", "lux-rg") // a socket path must be short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	s := newShim(proto.ShimConfig{
		RunID: "r1", Epoch: 1, Adapter: "generic", Workdir: dir, GraceSec: 1, RegistryProxy: registry,
		Init:    "[ -S .registry.sock ] && touch socket-at-init; touch init; while [ -e init ] && ! [ -e go ]; do sleep 0.02; done",
		Command: []string{"sh", "-c", "touch workload; exec sleep 50"},
	})
	s.runDir, s.registrySocket, s.registryAddr = dir, filepath.Join(dir, ".registry.sock"), reservedAddr(t)
	if setup != nil {
		setup(s)
	}
	rs := &runningShim{Shim: s, t: t, code: make(chan int, 1)}
	go func() { rs.code <- s.run() }()
	waitFor(t, func() bool { rs.conn, err = net.Dial("unix", s.socket()); return err == nil }, "no shim socket")
	rs.conn.SetDeadline(time.Now().Add(50 * time.Second))
	rs.r = bufio.NewReader(rs.conn)
	return rs
}

func (rs *runningShim) exists(name string) bool {
	_, err := os.Lstat(filepath.Join(rs.runDir, name))
	return err == nil
}

// send returns the reply line as it came.
func (rs *runningShim) send(m proto.ShimMsg) string {
	rs.t.Helper()
	sendShim(rs.t, rs.conn, m)
	line, err := rs.r.ReadString('\n')
	if err != nil {
		rs.t.Fatal(err)
	}
	noCredentials(rs.t, "a reply", line)
	return strings.TrimSpace(line)
}

const registryOK = `{"type":"registry","ok":true}`

func (rs *runningShim) accept(what string, s registryScope) {
	rs.t.Helper()
	if got := rs.send(scopeMsg(s)); got != registryOK {
		rs.t.Errorf("%s: %s", what, got)
	}
}

func (rs *runningShim) refuse(what string, m proto.ShimMsg, want string) {
	rs.t.Helper()
	var got proto.ShimMsg
	line := rs.send(m)
	if json.Unmarshal([]byte(line), &got) != nil || got.OK || got.Type != proto.ShimRegistry || got.Registry != nil || !strings.Contains(got.Error, want) {
		rs.t.Errorf("%s: %s, want an error with %q", what, line, want)
	}
}

func scopeMsg(s registryScope) proto.ShimMsg {
	return proto.ShimMsg{Type: proto.ShimRegistry, Registry: &proto.RegistryScope{Revision: s.revision, Host: s.host, RepoPrefix: s.repoPrefix,
		Region: s.region, Read: s.read, Push: s.push, Token: s.token, ExpiresAt: s.expiresAt}}
}

// get asks the proxy on each of its listeners, which must agree.
func (rs *runningShim) get(path string) (status int, body string) {
	rs.t.Helper()
	for i, at := range [][2]string{{"tcp", rs.registryAddr}, {"unix", rs.registrySocket}} {
		network, addr := at[0], at[1]
		c := http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{DisableKeepAlives: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			}}}
		res, err := c.Get("http://registry" + path)
		if err != nil {
			rs.t.Fatalf("%s %s: %v", network, path, err)
		}
		b, _ := io.ReadAll(res.Body)
		res.Body.Close()
		noCredentials(rs.t, network+" "+path, fmt.Sprint(res.Header, string(b)))
		if i > 0 && (res.StatusCode != status || string(b) != body) {
			rs.t.Errorf("%s: %d %s on the socket, %d %s on the port", path, res.StatusCode, b, status, body)
		}
		status, body = res.StatusCode, string(b)
	}
	return status, body
}

func (rs *runningShim) wantStatus(what, want string) {
	rs.t.Helper()
	if status, body := rs.get(registryStatusPath); status != 200 || body != want {
		rs.t.Errorf("%s: %d %s, want %s", what, status, body, want)
	}
}

func (rs *runningShim) start() {
	rs.t.Helper()
	rs.send(proto.ShimMsg{Type: proto.ShimStart})
	waitFor(rs.t, func() bool { return rs.exists("init") }, "init never ran")
}

// end waits for the shim's exit, then looks for the token in every file.
func (rs *runningShim) end() (proto.ExitInfo, string) {
	rs.t.Helper()
	await(rs.t, "the shim's exit", rs.code)
	if rs.exists("shim.sock") {
		rs.t.Error("the shim left its socket behind")
	}
	var output string
	err := filepath.WalkDir(rs.runDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		text := readFile(rs.t, path)
		noCredentials(rs.t, d.Name(), text)
		if d.Name() == proto.OutputFile(1) {
			output = text
		}
		return nil
	})
	var info proto.ExitInfo
	if jerr := json.Unmarshal([]byte(readFile(rs.t, filepath.Join(rs.runDir, proto.ExitFile(1)))), &info); err != nil || jerr != nil {
		rs.t.Fatal(err, jerr)
	}
	return info, output
}

// finish lets the workload start, then stops it.
func (rs *runningShim) finish() (output string) {
	rs.t.Helper()
	if err := os.WriteFile(filepath.Join(rs.runDir, "go"), nil, 0o600); err != nil {
		rs.t.Fatal(err)
	}
	waitFor(rs.t, func() bool { return rs.exists("workload") }, "the workload never started")
	rs.send(proto.ShimMsg{Type: proto.ShimStop, Reason: "test"})
	info, output := rs.end()
	if info.Reason != "stopped" {
		rs.t.Errorf("exit %+v", info)
	}
	return output
}

func TestShimRegistryScope(t *testing.T) {
	if !inShimProcess(t) {
		return
	}
	rs := startShim(t, true, nil)
	first := testRegistryScope()
	first.revision = 2
	if c, err := net.Dial("tcp", rs.registryAddr); err == nil {
		c.Close()
		t.Fatal("listening before the start")
	}
	rs.accept("before the start", first)
	rs.start()
	if !rs.exists("socket-at-init") {
		t.Error("init ran before the proxy listened")
	}
	const lists = `"ready":true,"read":["stem/*","team/app"],"push":["team/app"]}`
	rs.wantStatus("sent before the listeners", `{"revision":2,`+lists)
	if status, _ := rs.get("/v2/"); status != 200 {
		t.Errorf("ping: %d", status)
	}

	stale, invalid, misplaced := testRegistryScope(), testRegistryScope(), testRegistryScope()
	invalid.revision, invalid.region = 9, "no region"
	misplaced.revision, misplaced.host = 9, "AWS:"+testRegistryToken
	refuseAll := func(what, status string) {
		t.Helper()
		rs.refuse(what+", stale", scopeMsg(stale), "older")
		rs.refuse(what+", invalid", scopeMsg(invalid), "region")
		rs.refuse(what+", token as the host", scopeMsg(misplaced), "host")
		rs.refuse(what+", no scope", proto.ShimMsg{Type: proto.ShimRegistry}, "without a scope")
		rs.wantStatus(what, status)
	}
	refuseAll("first scope", `{"revision":2,`+lists)

	second := testRegistryScope()
	second.revision, second.read, second.push = 3, []string{"other"}, nil
	rs.accept("second", second)
	refuseAll("second scope", `{"revision":3,"ready":true,"read":["other"],"push":[]}`)
	if status, _ := rs.get("/v2/team/app/manifests/v1"); status != 403 {
		t.Errorf("a repository of the first scope: %d", status)
	}

	empty := revokedRegistryScope()
	empty.revision = 4
	rs.accept("empty", empty)
	refuseAll("empty scope", `{"revision":4,"ready":true,"read":[],"push":[]}`)
	if status, _ := rs.get("/v2/other/manifests/v1"); status != 403 {
		t.Errorf("revoked: %d", status)
	}
	rs.finish()
}

// The token in the wrong field, whether or not it is also in its own, is
// in no reply: the error names the field only.
func TestShimRegistryErrorsQuoteNothing(t *testing.T) {
	c, shim := net.Pipe()
	defer c.Close()
	c.SetDeadline(time.Now().Add(20 * time.Second))
	go newShim(proto.ShimConfig{RegistryProxy: true}).handleConn(shim)
	rs := &runningShim{t: t, conn: c, r: bufio.NewReader(c)}
	for field, set := range map[string]func(s *registryScope, v string){
		"host":    func(s *registryScope, v string) { s.host = v },
		"prefix":  func(s *registryScope, v string) { s.repoPrefix = v },
		"region":  func(s *registryScope, v string) { s.region = v },
		"read[1]": func(s *registryScope, v string) { s.read[1] = v },
		"push[0]": func(s *registryScope, v string) { s.push[0] = v },
	} {
		for _, v := range []string{testRegistryToken, "AWS:" + testRegistryToken} {
			for _, token := range []string{testRegistryToken, ""} {
				s := testRegistryScope()
				s.token = token
				set(&s, v)
				problem := field + " is not valid"
				if token == "" && strings.HasSuffix(field, "]") {
					problem = "token is empty" // checked before the lists
				}
				want := `{"type":"registry","error":"registry ` + problem + `"}`
				if got := rs.send(scopeMsg(s)); got != want {
					t.Errorf("%q as the %s, token %q: %s, want %s", v, field, token, got, want)
				}
			}
		}
	}
}

func TestShimRegistryNoScopeYet(t *testing.T) {
	if !inShimProcess(t) {
		return
	}
	rs := startShim(t, true, nil)
	rs.start()
	rs.wantStatus("no scope", `{"revision":0,"ready":false,"read":[],"push":[]}`)
	if status, _ := rs.get("/v2/"); status != 200 {
		t.Errorf("ping: %d", status)
	}
	if status, _ := rs.get("/v2/team/app/manifests/v1"); status != 503 {
		t.Errorf("before a scope: %d", status)
	}
	rs.accept("after the listeners", testRegistryScope())
	rs.wantStatus("scoped", `{"revision":1,"ready":true,"read":["stem/*","team/app"],"push":["team/app"]}`)
	rs.finish()
}

func TestShimWithoutRegistryProxy(t *testing.T) {
	if !inShimProcess(t) {
		return
	}
	rs := startShim(t, false, nil)
	rs.refuse("before the start", scopeMsg(testRegistryScope()), "no registry proxy")
	rs.start()
	rs.refuse("after the start", scopeMsg(testRegistryScope()), "no registry proxy")
	ln, err := net.Listen("tcp", rs.registryAddr)
	if err != nil {
		t.Fatalf("the proxy's port is taken: %v", err)
	}
	ln.Close()
	if rs.exists(".registry.sock") {
		t.Error("the proxy's socket exists")
	}
	rs.finish()
}

func TestShimRegistryPortTaken(t *testing.T) {
	if !inShimProcess(t) {
		return
	}
	rs := startShim(t, true, func(s *Shim) {
		ln, err := net.Listen("tcp", s.registryAddr)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ln.Close() })
	})
	rs.accept("before the start", testRegistryScope())
	rs.send(proto.ShimMsg{Type: proto.ShimStart})
	info, output := rs.end()
	if info.Reason != "start-failed" || !strings.Contains(info.Message, "registry proxy") || !strings.Contains(info.Message, rs.registryAddr) {
		t.Errorf("exit %+v", info)
	}
	if rs.exists("init") || rs.exists("workload") || strings.Contains(output, proto.EvWorkload) {
		t.Error("init or the workload ran")
	}
	if rs.env == nil {
		t.Error("no environment for the checkpoint a failed Run still stages")
	}
}

// An exec needs env, and could take the port.
func TestShimRegistryListensBeforeExec(t *testing.T) {
	if !inShimProcess(t) {
		return
	}
	rs := startShim(t, true, nil)
	// Stops run at red.Set, past its last use of mu before it publishes env.
	rs.red.mu.RLock()
	rs.send(proto.ShimMsg{Type: proto.ShimStart})
	waitFor(t, func() bool {
		free := rs.red.mu.TryRLock()
		if free {
			rs.red.mu.RUnlock()
		}
		return !free
	}, "run never set the secrets")
	rs.mu.Lock()
	rs.red.mu.RUnlock()
	waitFor(t, func() bool {
		c, err := net.Dial("tcp", rs.registryAddr)
		if err == nil {
			c.Close()
		}
		return err == nil
	}, "not listening before env is published")
	if rs.env != nil {
		t.Error("env was published without mu")
	}
	rs.mu.Unlock()
	rs.finish()
}

func TestShimRegistryAddresses(t *testing.T) {
	s := newShim(proto.ShimConfig{RegistryProxy: true})
	if s.registry == nil || s.registryAddr != "127.0.0.1:40999" || s.registrySocket != "/.lux/services/.registry.sock" {
		t.Errorf("proxy %v on %s and %s", s.registry != nil, s.registryAddr, s.registrySocket)
	}
	if s := newShim(proto.ShimConfig{}); s.registry != nil {
		t.Error("a proxy without the flag")
	}
}

func TestShimRegistryRefusedToken(t *testing.T) {
	if !inShimProcess(t) {
		return
	}
	f := newRegistryFakes(t)
	f.handleECR(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, r.Header.Get("Authorization")+testRegistryToken, http.StatusUnauthorized)
	})
	rs := startShim(t, true, func(s *Shim) { s.registry.ecr, s.registry.s3 = f.proxy.ecr, f.proxy.s3 })
	scope := testRegistryScope()
	scope.revision = 7
	rs.accept("scope", scope)
	rs.start()

	// With the output blocked, requests are still answered.
	rs.out.mu.Lock()
	for range 2 {
		if status, _ := rs.get("/v2/team/app/manifests/v1"); status != 503 {
			t.Errorf("refused token: %d", status)
		}
	}
	ecr, _ := f.seen()
	if len(ecr) != 4 {
		t.Errorf("%d requests reached the registry, want 4", len(ecr))
	}
	for _, r := range ecr {
		if user, token, _ := r.BasicAuth(); user != "AWS" || token != testRegistryToken {
			t.Errorf("the registry got Authorization %q", r.Header["Authorization"])
		}
	}
	rs.out.mu.Unlock()
	const event = `"event":{"data":{"phase":"refused","revision":7},"type":"lux.registry"}`
	path := filepath.Join(rs.runDir, proto.OutputFile(1))
	waitFor(t, func() bool { return strings.Contains(readFile(t, path), event) }, "no event")
	if output := rs.finish(); strings.Count(output, proto.EvRegistry) != 1 {
		t.Errorf("want one %s event: %s", proto.EvRegistry, output)
	}
}
