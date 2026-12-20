package adapter

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

// OpenCode 2.x through the opencode adapter, against `lux-fake acp
// --opencode2` (cmd/lux-fake/opencode2.go): lux builds its usual command,
// which must start a 2.x (no --port) and a 1.x (--port) alike.

var (
	fakeBinOnce sync.Once
	fakeBin     string
	fakeBinErr  []byte
)

// luxFake builds lux-fake once per test binary.
func luxFake(t *testing.T) string {
	t.Helper()
	fakeBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "lux-fake-")
		if err != nil {
			fakeBinErr = []byte(err.Error())
			return
		}
		fakeBin = filepath.Join(dir, "lux-fake")
		if out, err := exec.Command("go", "build", "-o", fakeBin, "github.com/marcioapm/lux/cmd/lux-fake").CombinedOutput(); err != nil {
			fakeBin, fakeBinErr = "", out
		}
	})
	if fakeBin == "" {
		t.Fatalf("build lux-fake: %s", fakeBinErr)
	}
	return fakeBin
}

// v2Sink keeps every event, as JSON, besides what inputSink keeps.
type v2Sink struct {
	inputSink
	evMu   sync.Mutex
	events []string
	out    bytes.Buffer
}

func (s *v2Sink) Event(typ string, v any) {
	b, _ := json.Marshal(v)
	s.evMu.Lock()
	s.events = append(s.events, typ+" "+string(b))
	s.evMu.Unlock()
	s.inputSink.Event(typ, v)
}

// Compacted also keeps the compaction among the events, as
// "lux.compacted", in order.
func (s *v2Sink) Compacted(c proto.Compaction) {
	b, _ := json.Marshal(c)
	s.evMu.Lock()
	s.events = append(s.events, "lux.compacted "+string(b))
	s.evMu.Unlock()
	s.inputSink.Compacted(c)
}

// eventsOf are the data of the events of type typ.
func (s *v2Sink) eventsOf(typ string) []string {
	s.evMu.Lock()
	defer s.evMu.Unlock()
	var out []string
	for _, e := range s.events {
		if t, d, _ := strings.Cut(e, " "); t == typ {
			out = append(out, d)
		}
	}
	return out
}

// Stdout keeps the agent's reply text, as the adapter writes it.
func (s *v2Sink) Stdout(b []byte) {
	s.evMu.Lock()
	s.out.Write(b)
	s.evMu.Unlock()
}

// reply is the agent's reply text so far.
func (s *v2Sink) reply() string {
	s.evMu.Lock()
	defer s.evMu.Unlock()
	return s.out.String()
}

// fakeRun is lux-fake running under the opencode adapter.
type fakeRun struct {
	t    *testing.T
	a    *ACP
	cmd  *exec.Cmd
	sink *v2Sink
	ran  chan error
}

// startFakeOpenCode starts lux-fake with args as the Run's command, as the
// shim does (the adapter's Command, the process in its own group), with
// cfg's prompt.
func startFakeOpenCode(t *testing.T, home string, cfg proto.ShimConfig, args ...string) *fakeRun {
	t.Helper()
	a := NewOpenCode()
	cfg.Command = append([]string{luxFake(t)}, args...)
	if cfg.Workdir == "" {
		cfg.Workdir = t.TempDir()
	}
	argv, err := a.Command(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Env = append(os.Environ(), "HOME="+home)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	r := &fakeRun{t: t, a: a, cmd: cmd, sink: &v2Sink{}, ran: make(chan error, 1)}
	go func() {
		r.ran <- a.Run(t.Context(), &Process{Cmd: cmd, Stdin: stdin, Stdout: stdout, Stderr: stderr}, cfg, r.sink)
	}()
	t.Cleanup(func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) })
	return r
}

// until waits for the sink's lines to satisfy ok.
func (r *fakeRun) until(what string, ok func(l []string) bool) {
	r.t.Helper()
	for end := time.Now().Add(fakeWait); !ok(r.sink.lines()); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			r.t.Fatalf("%s: %q\nevents:\n%s", what, r.sink.lines(), strings.Join(r.sink.events, "\n"))
		}
	}
}

// idleAfter waits for the Run to be idle after n turn ends.
func (r *fakeRun) idleAfter(n int) {
	r.t.Helper()
	r.until("idle after turn ends", func(l []string) bool {
		return count(l, "turn_end") >= n && l[len(l)-1] == "idle"
	})
}

// stop stops the Run and waits for the adapter and the agent.
func (r *fakeRun) stop() {
	r.t.Helper()
	_ = r.a.Stop()
	select {
	case <-r.ran:
	case <-time.After(10 * time.Second):
		r.t.Fatal("adapter did not return")
	}
	_ = r.cmd.Wait()
}

// session is the Run's session id.
func (r *fakeRun) session() string {
	r.a.mu.Lock()
	defer r.a.mu.Unlock()
	return r.a.session
}

// count is how many of the sink's lines are want.
func count(l []string, want string) int {
	n := 0
	for _, x := range l {
		if x == want {
			n++
		}
	}
	return n
}

// lux's usual command starts OpenCode 2, which refuses --port, and the
// Run works: a session, its prompt answered, idle. 1.x is still started
// with its server (the same command, lux-fake answering as 1.x).
func TestOpenCode2Starts(t *testing.T) {
	r := startFakeOpenCode(t, t.TempDir(), proto.ShimConfig{Prompt: "echo ready"}, "acp", "--opencode2")
	r.idleAfter(1)
	if r.session() == "" || r.a.bus != nil {
		t.Fatalf("session %q, bus %v", r.session(), r.a.bus)
	}
	if out := r.sink.reply(); !strings.Contains(out, "ready") {
		t.Fatalf("no reply: %q", out)
	}
	r.stop()

	v1 := startFakeOpenCode(t, t.TempDir(), proto.ShimConfig{Prompt: "echo ready"}, "acp")
	v1.idleAfter(1)
	if v1.a.steerBus() == nil || !v1.a.bus.isConnected() {
		t.Fatal("1.x started without its server")
	}
	v1.stop()
}

// A steer sent while OpenCode 2's tool runs goes as _session/steering: it
// joins the running turn, read at the next step (its line runs after the
// running one, before the turn's next), the turn ends once, and lux says
// it lands at the next step, without a receipt.
func TestOpenCode2SteerJoinsTheTurn(t *testing.T) {
	r := startFakeOpenCode(t, t.TempDir(), proto.ShimConfig{Prompt: "sh sleep 1 && echo FIRST\nsh echo SECOND"}, "acp", "--opencode2")
	r.until("the first tool running", func([]string) bool {
		return slices.ContainsFunc(r.sink.eventsOf("acp.tool_call_update"), func(d string) bool { return strings.Contains(d, "sleep 1") })
	})
	r.a.Deliver(proto.Input{RequestID: "s1", Text: "sh echo STEER"})
	r.idleAfter(1)
	l := r.sink.lines()
	if count(l, "turn_end") != 1 || !slices.Contains(l, "accepted s1 next_step receipt=false") || slices.ContainsFunc(l, func(x string) bool {
		return strings.HasPrefix(x, "failed") || strings.HasPrefix(x, "consumed")
	}) {
		t.Fatalf("lines %q", l)
	}
	var order []string
	for _, d := range r.sink.eventsOf("acp.tool_call_update") {
		for _, w := range []string{"FIRST", "STEER", "SECOND"} {
			if strings.Contains(d, `"status":"completed"`) && strings.Contains(d, "echo "+w) {
				order = append(order, w)
			}
		}
	}
	if !slices.Equal(order, []string{"FIRST", "STEER", "SECOND"}) {
		t.Fatalf("tool order %q", order)
	}
	r.stop()
}

// Input that comes while no turn runs (OpenCode 2 answers promptRequired,
// or lux knows it is idle) starts the next turn: never lost.
func TestOpenCode2InputWhenIdleStartsATurn(t *testing.T) {
	r := startFakeOpenCode(t, t.TempDir(), proto.ShimConfig{Prompt: "echo one"}, "acp", "--opencode2")
	r.idleAfter(1)
	r.a.Deliver(proto.Input{RequestID: "i1", Text: "echo two"})
	r.idleAfter(2)
	if l := r.sink.lines(); !slices.Contains(l, "accepted i1 next_step receipt=false") || !strings.Contains(r.sink.reply(), "two") {
		t.Fatalf("lines %q", l)
	}
	r.stop()
}

// An interrupt after a steer OpenCode 2 has already read (a step ran
// after it: its tool, then the next) leaves nothing to read: one turn
// end, then idle, no empty turn.
func TestOpenCode2InterruptAfterReadSteerAddsNoTurn(t *testing.T) {
	r := startFakeOpenCode(t, t.TempDir(), proto.ShimConfig{Prompt: "sh sleep 1 && echo FIRST\nsh sleep 30 && echo SECOND"}, "acp", "--opencode2")
	running := func(cmd, status string) func([]string) bool {
		return func([]string) bool {
			return slices.ContainsFunc(r.sink.eventsOf("acp.tool_call_update"), func(d string) bool {
				return strings.Contains(d, cmd) && strings.Contains(d, `"status":"`+status+`"`)
			})
		}
	}
	r.until("the first tool running", running("sleep 1", "in_progress"))
	r.a.Deliver(proto.Input{RequestID: "s1", Text: "sh echo STEER"})
	r.until("steer accepted", func(l []string) bool { return slices.Contains(l, "accepted s1 next_step receipt=false") })
	r.until("the steer's tool done", running("echo STEER", "completed"))
	r.until("the last tool running", running("sleep 30", "in_progress"))
	r.a.Deliver(proto.Input{RequestID: "int", Interrupt: true})
	r.idleAfter(1)
	time.Sleep(500 * time.Millisecond)
	if l := r.sink.lines(); count(l, "turn_end") != 1 || l[len(l)-1] != "idle" || count(l, "busy") != 1 {
		t.Fatalf("lines %q", l)
	}
	r.stop()
}

// "Interrupt now" on OpenCode 2: a steer it took during a long tool, then
// an interrupt with no text. OpenCode keeps the unread steer; lux starts
// the next turn at once so it is read (with an empty prompt), the Run is
// not left idle with it pending, and nothing fails.
func TestOpenCode2InterruptReadsTheUnreadSteer(t *testing.T) {
	r := startFakeOpenCode(t, t.TempDir(), proto.ShimConfig{Prompt: "sh sleep 30 && echo FIRST"}, "acp", "--opencode2")
	r.until("the tool running", func([]string) bool {
		return slices.ContainsFunc(r.sink.eventsOf("acp.tool_call_update"), func(d string) bool { return strings.Contains(d, "sleep 30") })
	})
	r.a.Deliver(proto.Input{RequestID: "c1", Text: "sh echo CARRIED"})
	r.until("steer accepted", func(l []string) bool { return slices.Contains(l, "accepted c1 next_step receipt=false") })
	r.a.Deliver(proto.Input{RequestID: "int", Interrupt: true})
	r.idleAfter(2)
	ran := slices.ContainsFunc(r.sink.eventsOf("acp.tool_call_update"), func(d string) bool {
		return strings.Contains(d, `"status":"completed"`) && strings.Contains(d, "CARRIED")
	})
	if l := r.sink.lines(); !ran || slices.ContainsFunc(l, func(x string) bool { return strings.HasPrefix(x, "failed") }) {
		t.Fatalf("carried steer ran %v; lines %q", ran, l)
	}
	r.stop()
}

// An interrupt that carries text on OpenCode 2: the text starts the next
// turn, and the unread steer is read with it, before it; one turn after
// the cancelled one, no empty one.
func TestOpenCode2InterruptingInputCarriesTheSteer(t *testing.T) {
	r := startFakeOpenCode(t, t.TempDir(), proto.ShimConfig{Prompt: "sh sleep 30 && echo FIRST"}, "acp", "--opencode2")
	r.until("the tool running", func([]string) bool {
		return slices.ContainsFunc(r.sink.eventsOf("acp.tool_call_update"), func(d string) bool { return strings.Contains(d, "sleep 30") })
	})
	r.a.Deliver(proto.Input{RequestID: "c1", Text: "echo carried"})
	r.until("steer accepted", func(l []string) bool { return slices.Contains(l, "accepted c1 next_step receipt=false") })
	r.a.Deliver(proto.Input{RequestID: "now", Interrupt: true, Text: "history"})
	r.idleAfter(2)
	time.Sleep(200 * time.Millisecond)
	if n := count(r.sink.lines(), "turn_end"); n != 2 {
		t.Fatalf("%d turn ends: %q", n, r.sink.lines())
	}
	if out := r.sink.reply(); !strings.Contains(out, "history: sh sleep 30 && echo FIRST | echo carried | history") {
		t.Fatalf("the carried steer was not read before the input: %q", out)
	}
	r.stop()
}

// OpenCode 2 reports a compaction with its summary over ACP: one
// lux.compacted, with the summary, for the Run's session.
func TestOpenCode2CompactionSummary(t *testing.T) {
	r := startFakeOpenCode(t, t.TempDir(), proto.ShimConfig{Prompt: "echo remember PERIWINKLE"}, "acp", "--opencode2")
	r.idleAfter(1)
	r.a.Deliver(proto.Input{Text: "compact"})
	r.idleAfter(2)
	c := r.sink.compactions()
	if len(c) != 1 || !strings.Contains(c[0], `"sessionId":"`+r.session()+`"`) || !strings.Contains(c[0], "PERIWINKLE") {
		t.Fatalf("compactions %q", c)
	}
	// lux.compacted comes right after the relayed update that completes
	// the compaction, as docs/adapters.md says.
	r.sink.evMu.Lock()
	ev := slices.Clone(r.sink.events)
	r.sink.evMu.Unlock()
	i := slices.IndexFunc(ev, func(e string) bool { return strings.HasPrefix(e, "lux.compacted ") })
	if i < 1 || !strings.HasPrefix(ev[i-1], "acp.compaction_update ") || !strings.Contains(ev[i-1], `"status":"completed"`) {
		t.Fatalf("events %q", ev)
	}
	r.stop()
}

// Resuming an OpenCode 2 session: the same session, and the compactions
// its replay shows again are not reported again.
func TestOpenCode2ResumeReportsNoOldCompaction(t *testing.T) {
	home := t.TempDir()
	r := startFakeOpenCode(t, home, proto.ShimConfig{Prompt: "compact"}, "acp", "--opencode2")
	r.idleAfter(1)
	session := r.session()
	r.stop()
	r2 := startFakeOpenCode(t, home, proto.ShimConfig{Resume: true, SessionID: session}, "acp", "--opencode2")
	r2.a.Deliver(proto.Input{Text: "history"})
	r2.idleAfter(1)
	if r2.session() != session || len(r2.sink.compactions()) != 0 {
		t.Fatalf("session %q (want %q), compactions %q", r2.session(), session, r2.sink.compactions())
	}
	r2.stop()
}
