package adapter

import (
	"encoding/json"
	"io"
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

// lux-fake speaks claude 2.1.353's interrupt (docs/agent-protocols.md §1):
// a line queued behind the interrupted turn is not cancelled but listed in
// still_queued and run as the next turn. Through the Claude adapter, the
// steer is accepted, then consumed once in the turn after the interrupted
// one; two turn ends, then idle; never failed.
func TestClaudeFakeInterruptRunsTheQueuedLineNext(t *testing.T) {
	l, rel, written := claudeFakeInterrupt(t)
	checkConsumedOnceInTheNextTurn(t, l)
	// The wire shape, as relayed: the interrupt's still_queued names the
	// steer's line, the interrupted turn ends aborted_tools, the steer's
	// line is written once (no resend), and each turn opens with an init.
	if want := `{"still_queued":["` + claudeUUID("steer-1") + `"]}`; !slices.Contains(rel.queued, want) {
		t.Errorf("control_response still_queued %q, want %s", rel.queued, want)
	}
	if !slices.Equal(rel.reasons, []string{"aborted_tools", "completed"}) {
		t.Errorf("terminal reasons %q", rel.reasons)
	}
	if rel.inits != 2 {
		t.Errorf("%d system/init lines, want one per turn (2)", rel.inits)
	}
	if slices.Contains(rel.cancelled, "cancelled "+claudeUUID("steer-1")) {
		t.Errorf("the steer's line was cancelled: %q", rel.cancelled)
	}
	if want := []string{claudeUUID("steer-1")}; !slices.Equal(written["echo steered"], want) {
		t.Errorf("the steer's line was written under %q, want once, under %q", written["echo steered"], want)
	}
}

// With LUX_FAKE_CLAUDE_CANCEL_QUEUED=1 lux-fake speaks the interrupt of
// Claude Code before 2.1.353 (dude's 2.1.283): the line queued behind the
// interrupted turn is cancelled with it, and lux writes it again under a
// new uuid; it is consumed once, in the next turn, never failed.
func TestClaudeFakeInterruptResendsACancelledQueuedLine(t *testing.T) {
	l, rel, written := claudeFakeInterrupt(t, "LUX_FAKE_CLAUDE_CANCEL_QUEUED=1")
	if !slices.Contains(rel.cancelled, "cancelled "+claudeUUID("steer-1")) {
		t.Errorf("the steer's line was not cancelled: %q", rel.cancelled)
	}
	if want := []string{claudeUUID("steer-1"), claudeUUID("steer-1#1")}; !slices.Equal(written["echo steered"], want) {
		t.Errorf("the steer's line was written under %q, want %q (written, then resent)", written["echo steered"], want)
	}
	checkConsumedOnceInTheNextTurn(t, l)
}

// checkConsumedOnceInTheNextTurn: steer-1 is consumed once, in the turn
// after the interrupted one, and never fails.
func checkConsumedOnceInTheNextTurn(t *testing.T, l []string) {
	t.Helper()
	consumed := slices.Index(l, "consumed steer-1")
	first := slices.Index(l, "turn_end")
	if first < 0 || consumed < first || !slices.Contains(l[consumed:], "turn_end") {
		t.Fatalf("the steer was not consumed in the turn after the interrupted one: %q", l)
	}
	if n := strings.Count(strings.Join(l, "\n"), "consumed steer-1"); n != 1 {
		t.Fatalf("consumed %d times: %q", n, l)
	}
	for _, s := range l {
		if strings.HasPrefix(s, "failed steer-1") {
			t.Fatalf("the steer failed: %q", l)
		}
	}
}

// claudeFakeInterrupt runs lux-fake's stream-json (env added to its
// environment) through the Claude adapter: a prompt whose second line is a
// long shell sleep, a steer once that tool has started, then an interrupt,
// until idle after the steer is consumed. It returns the sink's lines, the
// relays, and the uuids each text was written to the agent under, in order.
func claudeFakeInterrupt(t *testing.T, env ...string) ([]string, *clRelays, map[string][]string) {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "lux-fake")
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/marcioapm/lux/cmd/lux-fake").CombinedOutput(); err != nil {
		t.Fatalf("build lux-fake: %v\n%s", err, out)
	}
	c := NewClaude()
	cfg := proto.ShimConfig{Command: []string{bin}, Workdir: t.TempDir(), Prompt: "echo first\nsh sleep 30\necho never"}
	argv, err := c.Command(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir = cfg.Workdir
	cmd.Env = append(append(os.Environ(), "HOME="+t.TempDir()), env...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	sink := &inputSink{}
	rel := &clRelays{inputSink: sink, toolStarted: make(chan struct{})}
	w := &writtenLines{WriteCloser: stdin}
	ran := make(chan struct{})
	go func() {
		defer close(ran)
		_ = c.Run(t.Context(), &Process{Cmd: cmd, Stdin: w, Stdout: stdout, Stderr: stderr}, cfg, rel)
	}()
	sink.wait(t, "consumed prompt")
	// Into the sleep line: its Bash tool_use is out, past the step boundary
	// after "echo first".
	select {
	case <-rel.toolStarted:
	case <-waitTimeout():
		t.Fatalf("the sleep tool never started: %q", sink.lines())
	}
	c.Deliver(proto.Input{RequestID: "steer-1", Text: "echo steered"})
	sink.wait(t, "accepted steer-1 next_step receipt=true")
	if err := c.Interrupt(); err != nil {
		t.Fatal(err)
	}
	sink.wait(t, "consumed steer-1")
	sink.waitLast(t, "idle")
	_ = c.Stop()
	select {
	case <-ran:
	case <-time.After(10 * time.Second):
		t.Fatal("adapter did not return")
	}
	_ = cmd.Wait()
	return sink.lines(), rel, w.byText()
}

// writtenLines records the user lines the adapter writes to the agent.
type writtenLines struct {
	io.WriteCloser
	mu  sync.Mutex
	buf []byte
}

func (w *writtenLines) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.buf = append(w.buf, p...)
	w.mu.Unlock()
	return w.WriteCloser.Write(p)
}

// byText: the uuids each user line's text was written under, in order.
func (w *writtenLines) byText() map[string][]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string][]string{}
	for _, line := range strings.Split(string(w.buf), "\n") {
		var m struct {
			Type    string `json:"type"`
			UUID    string `json:"uuid"`
			Message struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal([]byte(line), &m) != nil || m.Type != "user" {
			continue
		}
		for _, b := range m.Message.Content {
			if b.Text != "" {
				out[b.Text] = append(out[b.Text], m.UUID)
			}
		}
	}
	return out
}

// clRelays records what lux-fake's stream-json said, from the adapter's
// claude.* relays.
type clRelays struct {
	*inputSink
	mu          sync.Mutex
	queued      []string
	reasons     []string
	inits       int
	cancelled   []string      // "cancelled <command_uuid>"
	toolStarted chan struct{} // closed at the first Bash tool_use block
}

func (s *clRelays) Event(typ string, data any) {
	if raw, ok := data.(json.RawMessage); ok {
		var m struct {
			Subtype        string `json:"subtype"`
			TerminalReason string `json:"terminal_reason"`
			State          string `json:"state"`
			CommandUUID    string `json:"command_uuid"`
			Message        struct {
				Content json.RawMessage `json:"content"`
			} `json:"message"`
			Response struct {
				Response json.RawMessage `json:"response"`
			} `json:"response"`
		}
		_ = json.Unmarshal(raw, &m)
		s.mu.Lock()
		switch {
		case typ == "claude.control_response":
			s.queued = append(s.queued, string(m.Response.Response))
		case typ == "claude.result":
			s.reasons = append(s.reasons, m.TerminalReason)
		case typ == "claude.system" && m.Subtype == "init":
			s.inits++
		case typ == "claude.assistant":
			var blocks []struct{ Type, Name string }
			_ = json.Unmarshal(m.Message.Content, &blocks)
			for _, b := range blocks {
				if b.Type == "tool_use" && b.Name == "Bash" {
					select {
					case <-s.toolStarted:
					default:
						close(s.toolStarted)
					}
				}
			}
		case typ == "claude.command_lifecycle" && m.State == "cancelled":
			s.cancelled = append(s.cancelled, "cancelled "+m.CommandUUID)
		}
		s.mu.Unlock()
	}
	s.inputSink.Event(typ, data)
}
