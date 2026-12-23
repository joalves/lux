package adapter

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

// claudeTranscript writes a transcript for session id under home's
// ~/.claude/projects, as Claude Code keeps one for a session run in cwd.
func claudeTranscript(t *testing.T, home, cwd, id string) {
	t.Helper()
	dir := filepath.Join(home, ".claude", "projects", strings.ReplaceAll(cwd, "/", "-"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, id+".jsonl"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// A resume whose session has a transcript in the restored state is
// --resume; one whose transcript is not there (the state was restored from
// before the session, or not at all) starts a new session instead. Where
// the transcripts are is not known, or the id is not a plain file name:
// --resume, as before.
func TestClaudeResumesOnlyASessionItCanFind(t *testing.T) {
	home := t.TempDir()
	claudeTranscript(t, home, "/workspace/repos/abs", "kept")
	cfgDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(cfgDir, "projects", "-w"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfgDir, "projects", "-w", "elsewhere.jsonl"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name    string
		env     []string
		session string
		resumed bool
	}{
		{"transcript there", []string{"HOME=" + home}, "kept", true},
		{"transcript missing", []string{"HOME=" + home}, "gone", false},
		{"CLAUDE_CONFIG_DIR", []string{"HOME=" + home, "CLAUDE_CONFIG_DIR=" + cfgDir}, "elsewhere", true},
		{"CLAUDE_CONFIG_DIR without it", []string{"HOME=" + home, "CLAUDE_CONFIG_DIR=" + cfgDir}, "kept", false},
		{"no home known", nil, "gone", true},
		{"not a file name", []string{"HOME=" + home}, "../kept", true},
		{"a pattern", []string{"HOME=" + home}, "*", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ad := NewClaude()
			ad.WorkloadEnv(c.env)
			argv, err := ad.Command(proto.ShimConfig{Command: []string{"claude"}, Resume: true, SessionID: c.session})
			if err != nil {
				t.Fatal(err)
			}
			if got := slices.Contains(argv, "--resume"); got != c.resumed {
				t.Fatalf("argv %q: --resume %v, want %v", argv, got, c.resumed)
			}
			if lost := ad.lost; (lost != "") == c.resumed {
				t.Fatalf("lost %q", lost)
			}
		})
	}
}

// eventLog is an inputSink that also keeps every event as "type data".
type eventLog struct{ *inputSink }

func (s eventLog) Event(typ string, data any) {
	b, _ := json.Marshal(data)
	s.add("event " + typ + " " + string(b))
	s.inputSink.Event(typ, data)
}

// A session Command could not resume is a new one: a warning and a
// lux.session.lost say so, and its first line is the recovery prompt (the
// original prompt and a note to inspect the workspace first), under a
// request id of its own; nothing is idle until that turn ends.
func TestClaudeLostSessionStartsAfreshWithTheOriginalPrompt(t *testing.T) {
	c := NewClaude()
	c.WorkloadEnv([]string{"HOME=" + t.TempDir()})
	cfg := proto.ShimConfig{Command: []string{"claude"}, Epoch: 2, Resume: true, SessionID: "fea2df30", Prompt: "Fix the flaky test"}
	if argv, _ := c.Command(cfg); slices.Contains(argv, "--resume") {
		t.Fatalf("argv %q resumes a session with no transcript", argv)
	}
	log := &inputSink{}
	w := startWireSink(t, c, cfg, eventLog{log})
	var line map[string]json.RawMessage
	select {
	case line = <-w.sent:
	case <-waitTimeout():
		t.Fatal("no recovery prompt")
	}
	var msg struct {
		Message struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"message"`
	}
	_ = json.Unmarshal(mustJSON(t, line), &msg)
	if str(line, "uuid") != claudeUUID(recoveryRequestID(2)) || len(msg.Message.Content) == 0 {
		t.Fatalf("first line %s", mustJSON(t, line))
	}
	text := msg.Message.Content[len(msg.Message.Content)-1].Text
	for _, want := range []string{"interrupted", "git status", "git log", "Fix the flaky test"} {
		if !strings.Contains(text, want) {
			t.Fatalf("recovery prompt %q lacks %q", text, want)
		}
	}
	w.send(clInit)
	w.send(clLifecycle(claudeUUID(recoveryRequestID(2)), "started"))
	w.send(clResult)
	w.send(clLifecycle(claudeUUID(recoveryRequestID(2)), "completed"))
	log.wait(t, "idle")
	w.exit()
	lines := log.lines()
	warning := slices.IndexFunc(lines, func(l string) bool {
		return strings.HasPrefix(l, "event "+proto.EvWarning+" ") && strings.Contains(l, "no transcript of session fea2df30")
	})
	lost := slices.Index(lines, `event `+proto.EvSessionLost+` {"reason":"no transcript in the restored state","sessionId":"fea2df30"}`)
	busy := slices.Index(lines, "busy")
	if warning < 0 || lost < 0 || busy < 0 || lost > busy {
		t.Fatalf("lines %q", lines)
	}
	if slices.Index(lines, "idle") < busy {
		t.Fatalf("idle before the recovery turn ended: %q", lines)
	}
}

// A resumed session keeps today's behaviour: no prompt is written, the Run
// is idle at once, and nothing says a session was lost.
func TestClaudeResumedSessionIsNotPrompted(t *testing.T) {
	home := t.TempDir()
	claudeTranscript(t, home, "/workspace", "kept")
	c := NewClaude()
	c.WorkloadEnv([]string{"HOME=" + home})
	cfg := proto.ShimConfig{Command: []string{"claude"}, Resume: true, SessionID: "kept", Prompt: "Fix the flaky test"}
	if argv, _ := c.Command(cfg); !slices.Contains(argv, "--resume") {
		t.Fatalf("argv %q", argv)
	}
	log := &inputSink{}
	w := startWireSink(t, c, cfg, eventLog{log})
	log.wait(t, "idle")
	w.none()
	w.exit()
	for _, l := range log.lines() {
		if strings.Contains(l, proto.EvSessionLost) {
			t.Fatalf("lines %q", log.lines())
		}
	}
}

// With no prompt in the spec, a new session is told what happened and to
// wait for instructions.
func TestClaudeRecoveryPromptWithoutAnOriginal(t *testing.T) {
	got := recoveryPrompt("  ")
	if !strings.Contains(got, "wait for instructions") || strings.Contains(got, "original task") {
		t.Fatalf("%q", got)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// lux-fake in stream-json mode keeps its transcripts where Claude Code
// does, and, like Claude Code, exits 1 on --resume of a session it has
// none of. Through the adapter, a session whose transcript is gone starts
// afresh and the agent runs the recovery prompt, instead of exiting 1.
func TestClaudeLostSessionWithLuxFake(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "lux-fake")
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/marcioapm/lux/cmd/lux-fake").CombinedOutput(); err != nil {
		t.Fatalf("build lux-fake: %v\n%s", err, out)
	}
	home, cwd := t.TempDir(), t.TempDir()
	// queued: inputs delivered before the agent starts, as a resumed Run's
	// next message is.
	run := func(cfg proto.ShimConfig, want string, queued ...proto.Input) (*eventSink, int) {
		t.Helper()
		ad := NewClaude()
		for _, in := range queued {
			ad.Deliver(in)
		}
		env := append(os.Environ(), "HOME="+home)
		ad.WorkloadEnv(env)
		argv, err := ad.Command(cfg)
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(argv[0], argv[1:]...)
		cmd.Env, cmd.Dir = env, cwd
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		stdin, _ := cmd.StdinPipe()
		stdout, _ := cmd.StdoutPipe()
		stderr, _ := cmd.StderrPipe()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		sink := &eventSink{}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = ad.Run(t.Context(), &Process{Cmd: cmd, Stdin: stdin, Stdout: stdout, Stderr: stderr}, cfg, sink)
		}()
		for end := time.Now().Add(fakeWait); !strings.Contains(sink.all(), want); time.Sleep(10 * time.Millisecond) {
			select {
			case <-done:
				t.Fatalf("the agent exited without %q:\n%s", want, sink.all())
			default:
			}
			if time.Now().After(end) {
				t.Fatalf("no %q in events:\n%s", want, sink.all())
			}
		}
		_ = ad.Stop()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("adapter did not return")
		}
		_ = cmd.Wait()
		return sink, cmd.ProcessState.ExitCode()
	}
	first, _ := run(proto.ShimConfig{Command: []string{bin}, Prompt: "echo first"}, "claude.turn_end")
	var session string
	for _, l := range strings.Split(first.all(), "\n") {
		if rest, ok := strings.CutPrefix(l, "claude.system "); ok {
			var m struct {
				SessionID string `json:"session_id"`
			}
			_ = json.Unmarshal([]byte(rest), &m)
			session = m.SessionID
		}
	}
	if session == "" {
		t.Fatalf("no session:\n%s", first.all())
	}
	matches, _ := filepath.Glob(filepath.Join(home, ".claude", "projects", "*", session+".jsonl"))
	if len(matches) != 1 {
		t.Fatalf("lux-fake kept no transcript where Claude Code would: %v", matches)
	}
	// The resumed session is there: resumed. A resume sends no prompt, and
	// lux-fake, like Claude Code, says nothing until it reads an input: the
	// next message, whose turn answers from the original session's history.
	again, _ := run(proto.ShimConfig{Command: []string{bin}, Resume: true, SessionID: session, Prompt: "echo first"}, "claude.turn_end",
		proto.Input{RequestID: "next", Text: "history"})
	if events := again.all(); strings.Contains(events, proto.EvSessionLost) || !strings.Contains(events, `"session_id":"`+session+`"`) ||
		!strings.Contains(events, "history: echo first | history") {
		t.Fatalf("the session with a transcript was not resumed:\n%s", events)
	}
	// Its transcript gone (the state restored from before it): a new session
	// runs the recovery prompt, whose last lines are the original prompt's
	// (lux-fake runs `echo first` again).
	if err := os.RemoveAll(filepath.Join(home, ".claude")); err != nil {
		t.Fatal(err)
	}
	lost, code := run(proto.ShimConfig{Command: []string{bin}, Epoch: 2, Resume: true, SessionID: session, Prompt: "echo first"},
		"claude.turn_end")
	events := lost.all()
	if code == 1 || !strings.Contains(events, proto.EvSessionLost) || strings.Contains(events, `"session_id":"`+session+`"`) ||
		!strings.Contains(events, "you said: [lux] Your previous session was interrupted") || !strings.Contains(events, `"text":"first"`) {
		t.Fatalf("exit %d, events:\n%s", code, events)
	}
}
