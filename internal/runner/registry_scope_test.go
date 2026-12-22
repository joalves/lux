package runner

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/net/dns/dnsmessage"

	"github.com/marcioapm/lux/internal/egress"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
)

// keeperRig is a scopeKeeper in a bubble, with the asks it made (each with
// its time since the start) and the scopes the shim got.
type keeperRig struct {
	*scopeKeeper
	start time.Time
	asks  []string
	at    []time.Duration
	given []*proto.RegistryScope
	fail  error
	// sync orders the test's reads of the above before the keeper's writes.
	sync sync.Mutex
}

func keeperTest(t *testing.T, reason string, f func(t *testing.T, k *keeperRig)) {
	synctest.Test(t, func(t *testing.T) {
		k := &keeperRig{start: time.Now()}
		k.scopeKeeper = newScopeKeeper(reason, func(r string) {
			k.sync.Lock()
			defer k.sync.Unlock()
			k.asks, k.at = append(k.asks, r), append(k.at, time.Since(k.start))
		}, func(s *proto.RegistryScope) error {
			if k.fail == nil {
				k.given = append(k.given, s)
			}
			return k.fail
		})
		ctx, cancel := context.WithCancel(t.Context())
		go k.run(ctx)
		synctest.Wait()
		f(t, k)
		cancel()
		synctest.Wait()
	})
}

// settle waits d, then for the keeper to have acted on it.
func (k *keeperRig) settle(d time.Duration) {
	k.sync.Lock()
	k.sync.Unlock()
	time.Sleep(d)
	synctest.Wait()
}

func keptScope(revision int, token string, ttl time.Duration) *proto.RegistryScope {
	return &proto.RegistryScope{Revision: revision, Token: token, ExpiresAt: time.Now().Add(ttl), Read: []string{"a"}}
}

func (k *keeperRig) mustTake(t *testing.T, s *proto.RegistryScope, want bool) {
	t.Helper()
	if took, err := k.take(s); err != nil || took != want {
		t.Fatalf("take revision %d: %v %v, want %v", s.Revision, took, err, want)
	}
	synctest.Wait()
}

// An unanswered ask is repeated after growing pauses, from seconds to
// about 5 minutes, for as long as it takes; an answer ends it.
func TestScopeAskPauses(t *testing.T) {
	keeperTest(t, proto.AskStart, func(t *testing.T, k *keeperRig) {
		if len(k.asks) != 1 || k.at[0] != 0 {
			t.Fatalf("asks %v at %v, want one at once", k.asks, k.at)
		}
		k.settle(2 * time.Hour)
		var last time.Duration
		for i := 1; i < len(k.at); i++ {
			gap, want := k.at[i]-k.at[i-1], min(registryAskMin<<(i-1), registryAskMax)
			if gap < want*8/10 || gap > want*12/10 {
				t.Fatalf("pause %d is %v, want about %v", i, gap, want)
			}
			last = gap
		}
		if last < 4*time.Minute || slices.ContainsFunc(k.asks, func(r string) bool { return r != proto.AskStart }) {
			t.Fatalf("last pause %v, asks %v", last, k.asks)
		}
		n := len(k.asks)
		// A new connection repeats it at once.
		k.repeat()
		k.settle(0)
		if len(k.asks) != n+1 {
			t.Fatal("not repeated on a new connection")
		}
		k.mustTake(t, keptScope(0, "tok-1", 12*time.Hour), true)
		k.repeat()
		k.settle(time.Hour)
		if len(k.asks) != n+1 || len(k.given) != 1 {
			t.Fatalf("%d asks after the answer", len(k.asks)-n-1)
		}
	})
}

// A renewal is asked for 30 to 40 minutes before the token's expiry, and
// not at all for a scope without a token.
func TestScopeRenewal(t *testing.T) {
	keeperTest(t, proto.AskAdopt, func(t *testing.T, k *keeperRig) {
		k.mustTake(t, keptScope(0, "tok-1", 12*time.Hour), true)
		k.settle(12*time.Hour - registryRenewLead - registryRenewSpread - time.Second)
		if len(k.asks) != 1 {
			t.Fatalf("asks %v at %v: too early", k.asks, k.at)
		}
		k.settle(registryRenewSpread + time.Second)
		if len(k.asks) < 2 || k.asks[1] != proto.AskRenew {
			t.Fatalf("asks %v: no renewal half an hour before the expiry", k.asks)
		}
		n := len(k.asks)
		k.mustTake(t, keptScope(0, "tok-2", 12*time.Hour), true)
		k.settle(11 * time.Hour)
		if len(k.asks) != n {
			t.Fatalf("asks %v after the renewal", k.asks[n:])
		}
		// A short-lived token is not a busy loop.
		k.mustTake(t, keptScope(1, "tok-3", time.Second), true)
		k.settle(registryRenewMin - time.Second)
		if len(k.asks) != n {
			t.Fatal("renewed at once")
		}
		k.mustTake(t, &proto.RegistryScope{Revision: 2}, true)
		n = len(k.asks)
		k.settle(48 * time.Hour)
		if len(k.asks) != n {
			t.Fatalf("asks %v for a scope without a token", k.asks[n:])
		}
	})
}

// A refusal of the token held is asked about at once, and until another
// token comes: the refused one again is no answer. A record about an
// earlier token or revision is ignored.
func TestScopeRefused(t *testing.T) {
	keeperTest(t, proto.AskStart, func(t *testing.T, k *keeperRig) {
		k.refused(0, time.Now().UnixMilli()) // nothing held yet
		k.settle(time.Second)
		if len(k.asks) != 1 {
			t.Fatalf("asks %v", k.asks)
		}
		first := keptScope(3, "tok-1", 12*time.Hour)
		k.mustTake(t, first, true)
		k.refused(3, time.Now().Add(-time.Millisecond).UnixMilli())
		k.refused(2, time.Now().UnixMilli())
		k.settle(time.Second)
		if len(k.asks) != 1 {
			t.Fatalf("asks %v for an earlier token's refusal", k.asks)
		}
		k.refused(3, time.Now().UnixMilli())
		k.settle(0)
		if len(k.asks) != 2 || k.asks[1] != proto.AskRefused {
			t.Fatalf("asks %v", k.asks)
		}
		k.mustTake(t, first, false)
		k.settle(0)
		if len(k.asks) != 2 {
			t.Fatal("asked again with no pause")
		}
		k.settle(3 * time.Second)
		if len(k.asks) != 3 {
			t.Fatalf("asks %v: gave up on the refused token's replacement", k.asks)
		}
		k.mustTake(t, keptScope(3, "tok-2", 12*time.Hour), true)
		// A late answer with the older token does not come back.
		k.mustTake(t, first, false)
		k.settle(time.Hour)
		if len(k.asks) != 3 || len(k.given) != 2 {
			t.Fatalf("asks %v, %d scopes", k.asks, len(k.given))
		}
	})
}

func TestScopeRevisions(t *testing.T) {
	keeperTest(t, proto.AskStart, func(t *testing.T, k *keeperRig) {
		k.fail = errors.New("shim not connected")
		if took, err := k.take(keptScope(5, "tok-0", 12*time.Hour)); took || err == nil {
			t.Fatal("held a scope the shim did not get")
		}
		k.settle(5 * time.Second)
		if len(k.asks) < 2 {
			t.Fatal("stopped asking after the shim did not get the scope")
		}
		k.fail = nil
		k.mustTake(t, keptScope(5, "tok-1", 12*time.Hour), true)
		k.mustTake(t, keptScope(4, "tok-2", 13*time.Hour), false)
		// A newer revision, whatever its token's expiry.
		k.mustTake(t, keptScope(6, "tok-3", 11*time.Hour), true)
		if n := len(k.given); n != 2 || k.given[1].Revision != 6 {
			t.Fatalf("%d scopes", n)
		}
	})
}

// wsLuxd is a luxd the runner reaches over a WebSocket: it keeps every
// registry.ask, answers each with answer's scope, and acks reports.
func wsLuxd(t *testing.T, r *Runner, answer func(n int, ask proto.Frame) []proto.Frame) (asks chan proto.Frame) {
	t.Helper()
	asks = make(chan proto.Frame, 100)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		ws, err := websocket.Accept(w, req, nil)
		if err != nil {
			return
		}
		defer ws.CloseNow()
		n := 0
		for {
			var f proto.Frame
			if readFrame(req.Context(), ws, &f) != nil {
				return
			}
			out := []proto.Frame{{Type: proto.MsgAck, ID: f.ID}}
			if f.Type == proto.MsgRegistryAsk {
				n++
				asks <- f
				out = answer(n, f)
			}
			for _, o := range out {
				b, _ := json.Marshal(o)
				if ws.Write(req.Context(), websocket.MessageText, b) != nil {
					return
				}
			}
		}
	}))
	ws, _, err := websocket.Dial(context.Background(), srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.conn.mu.Lock()
	r.conn.ws, r.conn.polling = ws, false
	r.conn.mu.Unlock()
	go func() {
		for {
			var f proto.Frame
			if readFrame(context.Background(), ws, &f) != nil {
				return
			}
			r.conn.dispatch(context.Background(), f)
		}
	}()
	t.Cleanup(func() { ws.CloseNow(); srv.Close() })
	return asks
}

func awaitAsk(t *testing.T, asks chan proto.Frame, epoch int) string {
	t.Helper()
	select {
	case f := <-asks:
		var a proto.RegistryAsk
		if f.RunID != "run1" || f.Epoch != epoch || json.Unmarshal(f.Data, &a) != nil {
			t.Fatalf("ask %+v", f)
		}
		return a.Reason
	case <-time.After(10 * time.Second):
		t.Fatal("no ask")
		return ""
	}
}

func (s *fakeShim) scopes() (out []string) {
	for _, m := range s.got() {
		if m.m.Type == proto.ShimRegistry {
			out = append(out, m.m.Registry.Token)
		}
	}
	return out
}

func registryAssign() proto.Assign {
	return proto.Assign{RunID: "run1", TenantID: "t1", Epoch: 2, Registry: &proto.AssignRegistry{Host: "123456789012.dkr.ecr.eu-west-1.amazonaws.com", Region: "eu-west-1"},
		Spec: spec.RunSpec{Image: spec.Image{Ref: "img"}, ResumePolicy: spec.ResumeNever, Network: spec.Network{Unrestricted: true}}}
}

// A placement from its start to a restarted runner's re-adoption: it asks
// at each, gives the shim luxd's answers and none meant for another epoch,
// and asks again when the registry refuses the token. The token is on no
// file and in no log line.
func TestRegistryScopeLifecycle(t *testing.T) {
	const token = "recognisable-registry-token"
	g := newReclaimRig(t, false)
	var logs bytes.Buffer
	g.r.log = slog.New(slog.NewJSONHandler(&lockedWriter{w: &logs}, &slog.HandlerOptions{Level: slog.LevelDebug}))
	g.r.conn.log, g.r.shimRegistry = g.r.log, true
	frame := func(epoch int, tok string, after time.Duration) proto.Frame {
		return proto.Frame{Type: proto.MsgRegistryScope, RunID: "run1", Epoch: epoch, Data: proto.Marshal(proto.RegistryScope{Token: token + tok, ExpiresAt: time.Now().Add(12*time.Hour + after)})}
	}
	answer := func(n int, ask proto.Frame) []proto.Frame {
		return []proto.Frame{frame(1, "-old-epoch", 0), frame(0, "-no-epoch", 0), {Type: proto.MsgRegistryScope, RunID: "run1", Epoch: 2, Data: []byte(`{"token":"` + token + `","expiresAt":"` + token + `"}`)},
			frame(2, "-"+string(rune('0'+n)), time.Duration(n)*time.Minute)}
	}
	asks := wsLuxd(t, g.r, answer)
	shim := listenShim(t, filepath.Join(g.rt, "shim.sock"), g.r.runDir("run1"))
	g.r.assign(g.ctx, registryAssign())
	p := g.r.placement("run1", 2)
	if why := awaitAsk(t, asks, 2); why != proto.AskStart {
		t.Fatalf("asked for %q at the start", why)
	}
	eventually(t, "the scope did not reach the shim", func() bool { return len(shim.scopes()) == 1 })
	if got := shim.got()[0].m.Type; got != proto.ShimStart {
		t.Fatalf("the shim got %s before its start", got)
	}
	var cfg proto.ShimConfig
	b, err := os.ReadFile(filepath.Join(g.rt, "config.json"))
	if err != nil || json.Unmarshal(b, &cfg) != nil || !cfg.RegistryProxy {
		t.Fatalf("shim config: %v %s", err, b)
	}

	refused := proto.Marshal(proto.Record{Seq: 1, Time: time.Now().UnixMilli(), Ch: "event", Event: json.RawMessage(`{"type":"lux.registry","data":{"phase":"refused","revision":0}}`)})
	writeFile(t, filepath.Join(g.rt, proto.OutputFile(2)), string(refused)+"\n")
	if why := awaitAsk(t, asks, 2); why != proto.AskRefused {
		t.Fatalf("asked for %q after the refusal", why)
	}
	eventually(t, "the new token did not reach the shim", func() bool { return len(shim.scopes()) == 2 })

	// A restarted runner: the same files, no memory. It reads the old
	// refusal again, which is no news.
	again := &Runner{cfg: g.r.cfg, log: g.r.log, pm: g.r.pm, placements: map[string]*placement{}, egress: g.r.egress, images: g.r.images,
		control: newSerialQueues(), shimRegistry: true}
	again.conn = newConn(again)
	again.uploads = newUploader(again)
	again.mounts.Store(runtimeVolume("run1"), g.rt)
	again.readopt(g.ctx)
	// Connected only now, as Run does: the ask made before is not lost.
	// Every ask gets the same token, as from luxd's cache: the keeper's own
	// and the repeat on Welcome can both go out.
	asks = wsLuxd(t, again, func(_ int, ask proto.Frame) []proto.Frame { return answer(1, ask) })
	again.onWelcome(g.ctx, proto.Welcome{Live: []proto.LivePlacement{{RunID: "run1", Epoch: 2}}})
	if why := awaitAsk(t, asks, 2); why != proto.AskAdopt {
		t.Fatalf("asked for %q at adoption", why)
	}
	eventually(t, "the re-adopted placement's shim got no scope", func() bool { return len(shim.scopes()) == 3 })
	for quiet := time.After(300 * time.Millisecond); quiet != nil; {
		select {
		case f := <-asks:
			var a proto.RegistryAsk
			if json.Unmarshal(f.Data, &a) != nil || a.Reason != proto.AskAdopt {
				t.Fatalf("asked again: %s", f.Data)
			}
		case <-quiet:
			quiet = nil
		}
	}
	if got, want := shim.scopes(), []string{token + "-1", token + "-2", token + "-1"}; !slices.Equal(got, want) {
		t.Fatalf("the shim got %v, want %v", got, want)
	}

	// The end: nothing is kept, and a late answer is dropped.
	writeFile(t, g.bin+".dead", "")
	adopted := again.placement("run1", 2)
	eventually(t, "the placements did not end", func() bool { return p.registryScope() == nil && adopted.registryScope() == nil })
	again.handleRegistryScope(frame(2, "-late", time.Hour))
	if n := len(shim.scopes()); n != 3 {
		t.Fatalf("%d scopes after the end", n)
	}
	for _, pl := range []*placement{p, adopted} {
		if !pl.waitDone(10 * time.Second) {
			t.Fatal("the placement did not finish")
		}
	}
	noToken := func(where, text string) {
		for _, s := range []string{token, strings.TrimRight(base64.StdEncoding.EncodeToString([]byte("AWS:"+token)), "=")[:30]} {
			if strings.Contains(text, s) {
				t.Errorf("the token is in %s", where)
			}
		}
	}
	noToken("the log", logs.String())
	if !strings.Contains(logs.String(), "registry scope dropped: malformed") || strings.Count(logs.String(), "registry scope dropped: no such") < 7 {
		t.Errorf("log:\n%s", logs.String())
	}
	_ = filepath.WalkDir(g.r.cfg.DataDir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			b, _ := os.ReadFile(path)
			noToken(path, string(b))
		}
		return nil
	})
}

// A Welcome wakes the keeper of an unanswered ask, and no other.
func TestWelcomeRepeatsRegistryAsks(t *testing.T) {
	r := &Runner{log: slog.New(slog.DiscardHandler), placements: map[string]*placement{}, hbNow: make(chan struct{}, 1)}
	give := func(*proto.RegistryScope) error { return nil }
	var live []proto.LivePlacement
	for _, run := range []string{"unanswered", "answered"} {
		p := newPlacement(r, proto.Assign{RunID: run, Epoch: 1}, nil)
		p.phase, p.registry = "running", newScopeKeeper(proto.AskStart, nil, give)
		r.placements[run] = p
		live = append(live, proto.LivePlacement{RunID: run, Epoch: 1})
	}
	answered := r.placements["answered"].registry
	if _, err := answered.take(keptScope(0, "tok-1", 12*time.Hour)); err != nil {
		t.Fatal(err)
	}
	<-answered.wake
	r.onWelcome(t.Context(), proto.Welcome{Live: live})
	if n := len(r.placements["unanswered"].registry.wake); n != 1 {
		t.Errorf("%d wake-ups for the unanswered ask, want 1", n)
	}
	if n := len(answered.wake); n != 0 {
		t.Errorf("%d wake-ups for the answered one", n)
	}
}

// Without the grant, or without a shim that serves the proxy, the shim is
// not told to serve it and nothing is asked for.
func TestRegistryProxyNeedsGrantAndShim(t *testing.T) {
	for name, c := range map[string]struct{ grant, shim, want bool }{
		"grant, old shim": {true, false, false},
		"no grant":        {false, true, false},
		"both":            {true, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			g := newReclaimRig(t, false)
			g.r.shimRegistry = c.shim
			a := registryAssign()
			if !c.grant {
				a.Registry = nil
			}
			p := newPlacement(g.r, a, nil)
			p.restoreState()
			if err := p.writeShimConfig(g.ctx, a.Spec, nil); err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(filepath.Join(g.rt, "config.json"))
			if err != nil || strings.Contains(string(b), `"registryProxy": true`) != c.want {
				t.Fatalf("%v %s", err, b)
			}
			p.askRegistryScope(proto.AskStart)
			if asks := p.registryScope() != nil; asks != c.want {
				t.Fatalf("asks for a scope: %v", asks)
			}
		})
	}
}

// A Run with a grant and restricted egress may also reach the registry and
// its region's layer bucket, on 443 only; its spec's rules are recorded as
// they were, and a re-adopting runner applies the same. An unrestricted
// Run, or one without a grant, gets nothing more.
func TestRegistryEgress(t *testing.T) {
	rules := []spec.EgressRule{{Host: "example.com"}}
	hosts := []string{"123456789012.dkr.ecr.eu-west-1.amazonaws.com", "prod-eu-west-1-starport-layer-bucket.s3.eu-west-1.amazonaws.com",
		"prod-eu-west-1-starport-layer-bucket.s3.dualstack.eu-west-1.amazonaws.com"}
	for name, c := range map[string]struct {
		grant, unrestricted bool
		want                []string
	}{
		"restricted":           {true, false, hosts},
		"unrestricted":         {true, true, nil},
		"restricted, no grant": {false, false, nil},
	} {
		t.Run(name, func(t *testing.T) {
			g := newReclaimRig(t, false)
			script, err := os.ReadFile(g.bin)
			if err != nil {
				t.Fatal(err)
			}
			// The Run's own bridge, on a gateway the DNS stub can bind.
			writeFile(t, g.bin, strings.Replace(string(script), "lux0 10.88.0.1", bridgeName("run1")+" 127.0.1.9", 1))
			g.r.shimRegistry = true
			a := registryAssign()
			a.Spec.Network = spec.Network{Unrestricted: c.unrestricted, Egress: rules}
			if !c.grant {
				a.Registry = nil
			}
			p := newPlacement(g.r, a, nil)
			p.restoreState()
			if _, err := p.setupNetwork(g.ctx, a.Spec); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(p.removeNetwork)
			st, err := readRunState(p.dir)
			if err != nil {
				t.Fatal(err)
			}
			if registryHosts(proto.AssignRegistry{}) != nil {
				t.Fatal("hosts for no registry")
			}
			if !slices.Equal(st.Egress.HTTPS, c.want) || !slices.Equal(st.Egress.Rules, rules) || !slices.Equal(st.Spec.Network.Egress, rules) {
				t.Fatalf("egress %+v, spec's %+v", st.Egress, st.Spec.Network)
			}
			allowed := func() (got []string) {
				for _, h := range append(slices.Clone(hosts), "s3.eu-west-1.amazonaws.com") {
					if stubAllows(t, "127.0.1.9:"+strconv.Itoa(egress.StubPort), h) {
						got = append(got, h)
					}
				}
				return got
			}
			if c.unrestricted {
				return // no stub: it resolves and reaches what it likes
			}
			if got := allowed(); !slices.Equal(got, c.want) {
				t.Fatalf("the Run may look up %v, want %v", got, c.want)
			}
			// Re-applied from the state on disk, as at adoption.
			if err := p.applyEgress(g.ctx, st.Egress); err != nil {
				t.Fatal(err)
			}
			if got := allowed(); !slices.Equal(got, c.want) {
				t.Fatalf("after adoption the Run may look up %v, want %v", got, c.want)
			}
		})
	}
}

// stubAllows: the DNS stub at addr knows name (it answers anything but
// refused; Unloaded resolves nothing).
func stubAllows(t *testing.T, addr, name string) bool {
	t.Helper()
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: 7})
	_ = b.StartQuestions()
	_ = b.Question(dnsmessage.Question{Name: dnsmessage.MustNewName(name + "."), Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET})
	q, err := b.Finish()
	if err != nil {
		t.Fatal(err)
	}
	c, err := net.Dial("udp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	buf := make([]byte, 1500)
	if _, err = c.Write(q); err == nil {
		var n int
		if n, err = c.Read(buf); err == nil {
			var h dnsmessage.Header
			var p dnsmessage.Parser
			if h, err = p.Start(buf[:n]); err == nil {
				return h.RCode != dnsmessage.RCodeRefused
			}
		}
	}
	t.Fatal(err)
	return false
}
