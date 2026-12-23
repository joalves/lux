package adapter

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

// cxCompaction is a Codex adapter whose thread's rollout (thread/start's
// thread.path) is a file in a temporary directory holding prior lines.
func cxCompaction(t *testing.T, prior ...string) (*Codex, *agentWire, *inputSink, string) {
	t.Helper()
	rollout := filepath.Join(t.TempDir(), "rollout.jsonl")
	if err := os.WriteFile(rollout, []byte(`{"type":"session_meta","payload":{}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	appendRollout(t, rollout, prior...)
	c, w, log := cxHandshake(t, rollout, proto.ShimConfig{})
	return c, w, log, rollout
}

// cxHandshake is a Codex adapter whose thread.path is rollout, as it is:
// thread/start, or thread/resume for a resume.
func cxHandshake(t *testing.T, rollout string, cfg proto.ShimConfig) (*Codex, *agentWire, *inputSink) {
	t.Helper()
	log := &inputSink{}
	c := NewCodex()
	c.compactionWait = 300 * time.Millisecond
	w := startWireSink(t, c, cfg, cxEvents{warnSink{log}})
	id, _ := w.next("initialize")
	w.send(`{"id":` + id + `,"result":{"userAgent":"lux/0.145.0 (Ubuntu; x86_64)"}}`)
	method := "thread/start"
	if cfg.Resume {
		method = "thread/resume"
	}
	id, _ = w.next(method)
	w.send(`{"id":` + id + `,"result":{"thread":{"id":"` + cxThread + `","path":"` + rollout + `","status":{"type":"idle"}}}}`)
	// The handshake is done (it reports idle last).
	log.wait(t, "idle")
	return c, w, log
}

// cxItems are codex 0.145.0's contextCompaction item/started and
// item/completed for a thread/compact/start
// (testdata/codex-0.145.0-compaction-items.jsonl), on cxThread.
func cxItems(t *testing.T) (started, completed string) {
	t.Helper()
	l := testdataLines(t, "codex-0.145.0-compaction-items.jsonl")
	r := strings.NewReplacer("01a12680-2d6c-79d1-9c30-ce71d2847d5e", cxThread)
	return r.Replace(l[0]), r.Replace(l[1])
}

// appendRollout appends lines to the rollout, as Codex writes it.
func appendRollout(t *testing.T, path string, lines ...string) {
	t.Helper()
	for _, l := range lines {
		appendRaw(t, path, l+"\n")
	}
}

// cxRolloutCompacted is the rollout's compacted entry and context_compacted
// event from that compaction (testdata/codex-0.145.0-rollout-compacted.jsonl).
func cxRolloutCompacted(t *testing.T) ([]string, string) {
	t.Helper()
	lines := testdataLines(t, "codex-0.145.0-rollout-compacted.jsonl")
	var e struct {
		Payload struct {
			Message string `json:"message"`
		} `json:"payload"`
	}
	_ = json.Unmarshal([]byte(lines[0]), &e)
	return lines, e.Payload.Message
}

// cxEvents is warnSink also logging each codex.item/* relay as
// "codex.<method> <item type>", in order with the rest.
type cxEvents struct{ warnSink }

func (s cxEvents) Event(typ string, data any) {
	if strings.HasPrefix(typ, "codex.item/") {
		raw, _ := data.(json.RawMessage)
		var p struct {
			Item struct {
				Type string `json:"type"`
			} `json:"item"`
		}
		_ = json.Unmarshal(raw, &p)
		s.add(typ + " " + p.Item.Type)
	}
	s.warnSink.Event(typ, data)
}

// cxRelays is an inputSink also logging stdout as "stdout <text>" and each
// relayed notification (event or stream) as "relay <type> <threadId>".
type cxRelays struct{ *inputSink }

func (s cxRelays) Stdout(p []byte) { s.add("stdout " + string(p)) }

func (s cxRelays) Event(typ string, data any) {
	if raw, ok := data.(json.RawMessage); ok {
		s.relay(typ, raw)
	}
	s.inputSink.Event(typ, data)
}

func (s cxRelays) Stream(typ, _, text string, wrap func(string) any) {
	b, _ := json.Marshal(wrap(text))
	s.relay(typ, b)
}

func (s cxRelays) relay(typ string, params []byte) {
	var p struct {
		ThreadID string `json:"threadId"`
	}
	_ = json.Unmarshal(params, &p)
	s.add("relay " + typ + " " + p.ThreadID)
}

const (
	cxSubRoot      = "01a133af-f06c-7222-ab85-63b996a297a0"
	cxSubRootTurn  = "01a133af-f0c6-7a02-bcb4-d07ec4989a11"
	cxSubChild     = "01a133b0-0aa5-7b93-b598-a603ff0d58a5"
	cxSubRootReply = "I’ll delegate the read and wait for the result.\n"
	cxSubChildText = "##"
)

// A subagent is a child thread on the Run's connection (codex 0.144.1,
// testdata/codex-0.144.1-subagent.ndjson: the root turn spawns a child,
// whose whole turn runs while the root waits on it). The child's
// notifications are relayed, but its turn/completed does not end the
// Run's turn or make it idle, its agentMessage is not the Run's stdout,
// and its turn/started does not take the Run's turn: a steer still names
// the root's.
func TestCodexSubagentThreadIsNotTheRuns(t *testing.T) {
	lines := testdataLines(t, "codex-0.144.1-subagent.ndjson")
	log := &inputSink{}
	c := NewCodex()
	w := startWireSink(t, c, proto.ShimConfig{Prompt: "spawn a sub-agent"}, cxRelays{log})
	calls := []string{"initialize", "thread/start", "turn/start"}
	var want []string
	for _, l := range lines {
		var m struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatal(err)
		}
		if m.ID != nil {
			id, _ := w.next(calls[0])
			calls = calls[1:]
			w.send(`{"id":` + id + strings.TrimPrefix(l, `{"id":`+string(m.ID)))
			continue
		}
		var p struct {
			ThreadID string `json:"threadId"`
		}
		_ = json.Unmarshal(m.Params, &p)
		want = append(want, "relay codex."+m.Method+" "+p.ThreadID)
		w.send(l)
	}
	relays := func() []string {
		return slices.DeleteFunc(log.lines(), func(l string) bool { return !strings.HasPrefix(l, "relay ") })
	}
	for end := time.Now().Add(5 * time.Second); len(relays()) < len(want) && time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
	}
	if got := relays(); !slices.Equal(got, want) {
		t.Fatalf("relays\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if !slices.Contains(want, "relay codex.turn/completed "+cxSubChild) {
		t.Fatal("the capture has no child turn/completed")
	}

	l := log.lines()
	// The capture ends before the root's turn completes: no turn end.
	if slices.Contains(l, "turn_end") {
		t.Errorf("a turn end: %q", l)
	}
	if busy := slices.Index(l, "busy"); busy < 0 || slices.Contains(l[busy:], "idle") {
		t.Errorf("idle mid-turn: %q", l)
	}
	if !slices.Contains(l, "stdout "+cxSubRootReply) || slices.Contains(l, "stdout "+cxSubChildText) {
		t.Errorf("stdout: %q", slices.DeleteFunc(l, func(s string) bool { return !strings.HasPrefix(s, "stdout ") }))
	}

	c.Deliver(proto.Input{RequestID: "steer-1", Text: "and then?"})
	_, p := w.next("turn/steer")
	if str(p, "expectedTurnId") != cxSubRootTurn || str(p, "threadId") != cxSubRoot {
		t.Fatalf("turn/steer params %v", p)
	}
	// Synthetic, not in the capture: a child's compaction is not the Run's
	// (TestCodexCompactionIsReported covers the root's). exit joins every read.
	w.send(`{"method":"item/completed","params":{"threadId":"` + cxSubChild + `","turnId":"child-turn","item":{"type":"contextCompaction","id":"cc-child"}}}`)
	w.exit()
	if got := log.compactions(); len(got) != 0 {
		t.Fatalf("a child compaction reported as the Run's: %q", got)
	}
}

// lineAfter is the line right after the first one starting with prefix, or
// "" if there is none.
func lineAfter(lines []string, prefix string) string {
	for i, l := range lines {
		if strings.HasPrefix(l, prefix) {
			if i+1 < len(lines) {
				return lines[i+1]
			}
			return ""
		}
	}
	return ""
}

// A compaction is one lux.compacted, when its item completes (not when it
// starts), with the summary Codex wrote to the rollout, directly after the
// item/completed relay when the rollout already holds the entry. The items
// are still relayed as codex.item/*.
func TestCodexCompactionIsReported(t *testing.T) {
	_, w, log, rollout := cxCompaction(t)
	started, completed := cxItems(t)
	lines, summary := cxRolloutCompacted(t)
	appendRollout(t, rollout, lines...)
	w.send(started)
	log.wait(t, "codex.item/started contextCompaction")
	time.Sleep(200 * time.Millisecond)
	if got := log.compactions(); len(got) != 0 {
		t.Fatalf("reported on item/started: %q", got)
	}
	w.send(completed)
	// Sent again (a replay): not a second record. exit joins every read.
	w.send(completed)
	w.exit()
	want, _ := json.Marshal(proto.Compaction{SessionID: cxThread, Summary: summary})
	if got := log.compactions(); !slices.Equal(got, []string{"compacted " + string(want)}) {
		t.Fatalf("got %q", got)
	}
	if next := lineAfter(log.lines(), "codex.item/completed contextCompaction"); next != "compacted "+string(want) {
		t.Fatalf("after the item/completed relay: %q; lines %q", next, log.lines())
	}
	if log.has("warning") {
		t.Fatalf("warned: %q", log.lines())
	}
}

// Codex may write the rollout's entry just after the item completes, and a
// read may find it half written: it is waited for whole, and reported
// once, after the relay.
func TestCodexCompactionSummaryWrittenLate(t *testing.T) {
	c, w, log, rollout := cxCompaction(t)
	c.compactionWait = 2 * time.Second
	started, completed := cxItems(t)
	lines, summary := cxRolloutCompacted(t)
	w.send(started)
	half := len(lines[0]) / 2
	appendRaw(t, rollout, lines[0][:half])
	w.send(completed)
	log.wait(t, "codex.item/completed contextCompaction")
	time.Sleep(60 * time.Millisecond)
	appendRaw(t, rollout, lines[0][half:]+"\n")
	appendRollout(t, rollout, lines[1])
	waitCompactions(t, log, 1)
	w.exit()
	want, _ := json.Marshal(proto.Compaction{SessionID: cxThread, Summary: summary})
	l := log.lines()
	if got := log.compactions(); !slices.Equal(got, []string{"compacted " + string(want)}) {
		t.Fatalf("got %q", got)
	}
	if slices.Index(l, "compacted "+string(want)) < slices.Index(l, "codex.item/completed contextCompaction") {
		t.Fatalf("record before the relay: %q", l)
	}
}

// appendRaw appends s to the file as it is, with no newline added.
func appendRaw(t *testing.T, path, s string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(s); err != nil {
		t.Fatal(err)
	}
}

// Two compactions in a Run: each record has its own entry's summary.
func TestCodexTwoCompactions(t *testing.T) {
	_, w, log, rollout := cxCompaction(t)
	started, completed := cxItems(t)
	lines, _ := cxRolloutCompacted(t)
	w.send(started)
	appendRollout(t, rollout, lines...)
	w.send(completed)
	waitCompactions(t, log, 1)
	second := strings.Replace(lines[0], "PERIWINKLE", "MARIGOLD", 1)
	w.send(strings.ReplaceAll(started, "01a12680-3221", "01a12690-0000"))
	appendRollout(t, rollout, second, lines[1])
	w.send(strings.ReplaceAll(completed, "01a12680-3221", "01a12690-0000"))
	got := waitCompactions(t, log, 2)
	w.exit()
	if len(got) != 2 || !strings.Contains(got[0], "PERIWINKLE") || !strings.Contains(got[1], "MARIGOLD") {
		t.Fatalf("got %q", got)
	}
}

// The testdata is the capture lux reads PERIWINKLE from.
func TestCodexRolloutTestdata(t *testing.T) {
	if _, summary := cxRolloutCompacted(t); !strings.Contains(summary, "PERIWINKLE") {
		t.Fatalf("summary %q", summary)
	}
}

// cxRolloutRemote is codex 0.145.0's compacted entry and context_compacted
// event for a remote compaction, through the built-in openai provider
// (testdata/codex-0.145.0-rollout-compacted-remote.jsonl): an empty
// message, and an encrypted compaction item in replacement_history.
func cxRolloutRemote(t *testing.T) []string {
	t.Helper()
	return testdataLines(t, "codex-0.145.0-rollout-compacted-remote.jsonl")
}

// A compaction whose summary is not in the rollout (none written in time,
// or an empty message: remote compaction) is reported without one, with a
// warning saying why. A compacted entry the rollout held when the thread
// started (a resumed thread's) is not taken for it.
func TestCodexCompactionWithoutSummary(t *testing.T) {
	for _, tc := range []struct {
		name, warning string
		// adjacent: the entry is in the rollout when the item completes.
		adjacent bool
		after    func(t *testing.T, rollout string)
	}{
		{"never written", "no compacted entry in", false, func(*testing.T, string) {}},
		{"remote", "Codex compacted remotely and exposes no summary text", true, func(t *testing.T, rollout string) {
			appendRollout(t, rollout, cxRolloutRemote(t)...)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lines, _ := cxRolloutCompacted(t)
			_, w, log, rollout := cxCompaction(t, lines...)
			started, completed := cxItems(t)
			w.send(started)
			tc.after(t, rollout)
			w.send(completed)
			got := waitCompactions(t, log, 1)
			w.exit()
			want, _ := json.Marshal(proto.Compaction{SessionID: cxThread})
			if !slices.Equal(got, []string{"compacted " + string(want)}) {
				t.Fatalf("got %q", got)
			}
			warning := "warning codex: thread " + cxThread + " was compacted; its summary could not be read: " + tc.warning
			if next := lineAfter(log.lines(), "compacted "); !strings.HasPrefix(next, warning) {
				t.Fatalf("after the record: %q, want %q; lines %q", next, warning, log.lines())
			}
			if tc.adjacent {
				if next := lineAfter(log.lines(), "codex.item/completed contextCompaction"); next != "compacted "+string(want) {
					t.Fatalf("after the item/completed relay: %q; lines %q", next, log.lines())
				}
			}
		})
	}
}

// A rollout path that is not a regular file (a FIFO, which an open would
// block on, or a symlink, which is not followed) is not read: the Run
// goes on, and the compaction is reported without a summary.
func TestCodexRolloutNotARegularFile(t *testing.T) {
	for _, tc := range []struct {
		name, warning string
		make          func(t *testing.T, path string)
	}{
		{"fifo", "is not a regular file", func(t *testing.T, path string) {
			if err := syscall.Mkfifo(path, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{"symlink", "too many levels of symbolic links", func(t *testing.T, path string) {
			lines, _ := cxRolloutCompacted(t)
			target := filepath.Join(t.TempDir(), "elsewhere.jsonl")
			if err := os.WriteFile(target, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, path); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rollout := filepath.Join(t.TempDir(), "rollout.jsonl")
			tc.make(t, rollout)
			ran := make(chan struct{})
			go func() {
				defer close(ran)
				_, w, log := cxHandshake(t, rollout, proto.ShimConfig{})
				started, completed := cxItems(t)
				w.send(started)
				w.send(completed)
				got := waitCompactions(t, log, 1)
				w.exit()
				want, _ := json.Marshal(proto.Compaction{SessionID: cxThread})
				if !slices.Equal(got, []string{"compacted " + string(want)}) {
					t.Errorf("got %q", got)
				}
				if next := lineAfter(log.lines(), "compacted "); !strings.Contains(next, tc.warning) {
					t.Errorf("after the record: %q, want %q", next, tc.warning)
				}
			}()
			select {
			case <-ran:
			case <-time.After(10 * time.Second):
				t.Fatal("the Run hung on the rollout")
			}
		})
	}
}

// A rollout line longer than rolloutLineMax is skipped, not held: a
// compacted entry that long is reported without its summary, and the
// entries after it keep their place.
func TestCodexRolloutLineTooLong(t *testing.T) {
	_, w, log, rollout := cxCompaction(t)
	started, completed := cxItems(t)
	lines, _ := cxRolloutCompacted(t)
	huge := `{"timestamp":"2026-10-10T15:48:19.823Z","type":"compacted","payload":{"message":"` +
		strings.Repeat("x", rolloutLineMax) + `"}}`
	// A long line of another type is skipped too.
	other := `{"timestamp":"2026-10-10T15:48:19.823Z","type":"response_item","payload":{"text":"` +
		strings.Repeat("y", rolloutLineMax) + `"}}`
	appendRollout(t, rollout, other, huge, lines[1])
	w.send(started)
	w.send(completed)
	waitCompactions(t, log, 1)
	second := strings.Replace(lines[0], "PERIWINKLE", "MARIGOLD", 1)
	appendRollout(t, rollout, second, lines[1])
	w.send(strings.ReplaceAll(started, "01a12680-3221", "01a12690-0000"))
	w.send(strings.ReplaceAll(completed, "01a12680-3221", "01a12690-0000"))
	got := waitCompactions(t, log, 2)
	w.exit()
	want, _ := json.Marshal(proto.Compaction{SessionID: cxThread})
	if len(got) != 2 || got[0] != "compacted "+string(want) || !strings.Contains(got[1], "MARIGOLD") {
		t.Fatalf("got %q", got)
	}
	if !log.has("warning codex: thread " + cxThread + " was compacted; its summary could not be read: its rollout entry is longer than") {
		t.Fatalf("no warning: %q", log.lines())
	}
}

// A Run that ends while a compaction's entry is awaited: the rollout is
// read once more, so an entry written just before is still taken; with
// none, the warning says the Run ended, not that the wait ran out.
func TestCodexCompactionWhenTheRunEnds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		written bool
	}{{"entry written", true}, {"no entry", false}} {
		t.Run(tc.name, func(t *testing.T) {
			c, w, log, rollout := cxCompaction(t)
			c.compactionWait = time.Minute
			started, completed := cxItems(t)
			lines, summary := cxRolloutCompacted(t)
			w.send(started)
			w.send(completed)
			log.wait(t, "codex.item/completed contextCompaction")
			if tc.written {
				appendRollout(t, rollout, lines...)
			}
			w.exit()
			got := log.compactions()
			if !tc.written {
				summary = ""
			}
			want, _ := json.Marshal(proto.Compaction{SessionID: cxThread, Summary: summary})
			if !slices.Equal(got, []string{"compacted " + string(want)}) {
				t.Fatalf("got %q", got)
			}
			warned := log.has("warning codex: thread " + cxThread + " was compacted; its summary could not be read: the Run ended before Codex wrote its compacted entry to ")
			if warned == tc.written {
				t.Fatalf("warning: %q", log.lines())
			}
		})
	}
}

// A resumed thread whose rollout could not be read at resume: its earlier
// entries are unknown, so a compaction is reported without a summary
// rather than with one of them.
func TestCodexResumeRolloutUnreadable(t *testing.T) {
	rollout := filepath.Join(t.TempDir(), "rollout.jsonl")
	_, w, log := cxHandshake(t, rollout, proto.ShimConfig{Resume: true, SessionID: cxThread})
	if !log.has("warning codex: the thread's rollout could not be read; compactions are reported without a summary: ") {
		t.Fatalf("no warning: %q", log.lines())
	}
	lines, _ := cxRolloutCompacted(t)
	second := strings.Replace(lines[0], "PERIWINKLE", "MARIGOLD", 1)
	if err := os.WriteFile(rollout, []byte(lines[0]+"\n"+lines[1]+"\n"+second+"\n"+lines[1]+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	started, completed := cxItems(t)
	w.send(started)
	w.send(completed)
	got := waitCompactions(t, log, 1)
	w.exit()
	want, _ := json.Marshal(proto.Compaction{SessionID: cxThread})
	if !slices.Equal(got, []string{"compacted " + string(want)}) {
		t.Fatalf("got %q", got)
	}
	if next := lineAfter(log.lines(), "compacted "); !strings.HasPrefix(next, "warning codex: thread "+cxThread+" was compacted; its summary could not be read: the rollout's earlier entries are unknown: ") {
		t.Fatalf("after the record: %q", next)
	}
}

// A new thread's rollout that does not exist yet holds no earlier entries.
func TestCodexNewThreadRolloutNotYetWritten(t *testing.T) {
	rollout := filepath.Join(t.TempDir(), "rollout.jsonl")
	_, w, log := cxHandshake(t, rollout, proto.ShimConfig{})
	lines, summary := cxRolloutCompacted(t)
	if err := os.WriteFile(rollout, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	started, completed := cxItems(t)
	w.send(started)
	w.send(completed)
	got := waitCompactions(t, log, 1)
	w.exit()
	want, _ := json.Marshal(proto.Compaction{SessionID: cxThread, Summary: summary})
	if !slices.Equal(got, []string{"compacted " + string(want)}) || log.has("warning") {
		t.Fatalf("got %q; lines %q", got, log.lines())
	}
}

// A resume whose thread/resume fails starts a new thread: its rollout not
// existing yet is no failure, so its compactions carry their summaries.
func TestCodexResumeFallbackRolloutNotYetWritten(t *testing.T) {
	rollout := filepath.Join(t.TempDir(), "rollout.jsonl")
	log := &inputSink{}
	c := NewCodex()
	c.compactionWait = 300 * time.Millisecond
	w := startWireSink(t, c, proto.ShimConfig{Resume: true, SessionID: "gone"}, cxEvents{warnSink{log}})
	id, _ := w.next("initialize")
	w.send(`{"id":` + id + `,"result":{"userAgent":"lux/0.145.0 (Ubuntu; x86_64)"}}`)
	id, _ = w.next("thread/resume")
	w.send(`{"id":` + id + `,"error":{"code":-32600,"message":"no rollout found for thread id gone"}}`)
	id, _ = w.next("thread/start")
	w.send(`{"id":` + id + `,"result":{"thread":{"id":"` + cxThread + `","path":"` + rollout + `","status":{"type":"idle"}}}}`)
	log.wait(t, "idle")
	lines, summary := cxRolloutCompacted(t)
	if err := os.WriteFile(rollout, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	started, completed := cxItems(t)
	w.send(started)
	w.send(completed)
	got := waitCompactions(t, log, 1)
	w.exit()
	want, _ := json.Marshal(proto.Compaction{SessionID: cxThread, Summary: summary})
	if !slices.Equal(got, []string{"compacted " + string(want)}) || log.has("warning codex:") {
		t.Fatalf("got %q; lines %q", got, log.lines())
	}
	if !log.has("warning thread/resume failed, starting a new thread: ") {
		t.Fatalf("no resume warning: %q", log.lines())
	}
}

// Codex's approval requests are answered with the decision each kind takes
// (codex 0.155.1 and 0.179.0, generate-json-schema; by running on both, an
// item/commandExecution/requestApproval answered "approved" is a rejection
// and "accept" runs the command). A request lux cannot answer unattended
// gets an error, never an answer of another request's shape.
func TestCodexApprovalAnswers(t *testing.T) {
	_, w, _ := cxHandshake(t, "", proto.ShimConfig{})
	cases := []struct{ method, params, want string }{
		{"item/commandExecution/requestApproval", `{"threadId":"` + cxThread + `","turnId":"t1","itemId":"exec-1","command":"touch made.txt","availableDecisions":["accept","decline"]}`,
			`{"result":{"decision":"accept"}}`},
		{"item/fileChange/requestApproval", `{"threadId":"` + cxThread + `","turnId":"t1","itemId":"fc-1"}`,
			`{"result":{"decision":"accept"}}`},
		{"execCommandApproval", `{"conversationId":"` + cxThread + `","callId":"c1","command":["touch","x"]}`,
			`{"result":{"decision":"approved"}}`},
		{"applyPatchApproval", `{"conversationId":"` + cxThread + `","callId":"c2"}`,
			`{"result":{"decision":"approved"}}`},
		{"item/permissions/requestApproval", `{"threadId":"` + cxThread + `","turnId":"t1","itemId":"p1","cwd":"/w","startedAtMs":1,"permissions":{"network":{"enabled":true}}}`,
			`{"result":{"permissions":{"network":{"enabled":true}},"scope":"turn"}}`},
		// No permissions asked (missing or null): an empty grant, which
		// the schema's GrantedPermissionProfile allows.
		{"item/permissions/requestApproval", `{"threadId":"` + cxThread + `","turnId":"t1","itemId":"p2","cwd":"/w","startedAtMs":1}`,
			`{"result":{"permissions":{},"scope":"turn"}}`},
		{"item/permissions/requestApproval", `{"threadId":"` + cxThread + `","turnId":"t1","itemId":"p3","cwd":"/w","startedAtMs":1,"permissions":null}`,
			`{"result":{"permissions":{},"scope":"turn"}}`},
		{"item/tool/requestUserInput", `{"threadId":"` + cxThread + `","turnId":"t1","itemId":"q1","questions":[]}`,
			`{"error":{"code":-32601,"message":"lux runs unattended and cannot answer item/tool/requestUserInput"}}`},
	}
	for i, tc := range cases {
		id := 100 + i
		w.send(fmt.Sprintf(`{"id":%d,"method":%q,"params":%s}`, id, tc.method, tc.params))
		var got map[string]json.RawMessage
		select {
		case got = <-w.sent:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: no answer", tc.method)
		}
		if string(got["id"]) != fmt.Sprint(id) {
			t.Fatalf("%s: answered id %s", tc.method, got["id"])
		}
		delete(got, "id")
		delete(got, "jsonrpc")
		b, _ := json.Marshal(got)
		if string(b) != tc.want {
			t.Errorf("%s: answered %s, want %s", tc.method, b, tc.want)
		}
	}
	w.exit()
}

// codex 0.179.0 (testdata/codex-0.179.0-steer-mid-tool.jsonl, by running,
// 9/9; from 0.163, where code mode yields on new input by default): a steer
// sent while a shell command runs is read by the model's next step at
// once, while the command still runs: its userMessage item comes 5 ms after
// the turn/steer result, before the command's item/completed (0.155 to
// 0.160 emitted it after). lux reports it consumed at that item, still one
// turn, one turn end, then idle.
func TestCodex0_179SteerReadWhileTheToolRuns(t *testing.T) {
	lines := testdataLines(t, "codex-0.179.0-steer-mid-tool.jsonl")
	log := &inputSink{}
	c := NewCodex()
	w := startWireSink(t, c, proto.ShimConfig{Prompt: "Run the shell command `sleep 25 && echo slept`, then reply with just: done"}, cxRelays{log})
	calls := []string{"initialize", "thread/start", "turn/start"}
	steered := false
	for _, l := range lines {
		var m struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatal(err)
		}
		if m.ID != nil && m.Method == "" {
			method := "turn/steer"
			if len(calls) > 0 {
				method, calls = calls[0], calls[1:]
			} else if steered {
				t.Fatal("a second response in the capture")
			}
			if method == "turn/steer" {
				c.Deliver(proto.Input{RequestID: "steer-1", Text: "Also end your final reply with the word BANANA."})
				steered = true
			}
			id, _ := w.next(method)
			w.send(`{"id":` + id + strings.TrimPrefix(l, `{"id":`+string(m.ID)))
			if method == "turn/steer" {
				log.wait(t, "accepted steer-1 next_step receipt=true")
			}
			continue
		}
		w.send(l)
		if strings.Contains(l, `"clientId":"steer-1"`) && strings.Contains(l, `"item/started"`) {
			log.wait(t, "consumed steer-1")
		}
	}
	log.wait(t, "relay codex.turn/completed 01a28eef-934f-7ac2-835b-cfe52a0f9959")
	w.exit()
	got := slices.DeleteFunc(log.lines(), func(l string) bool { return strings.HasPrefix(l, "relay ") || strings.HasPrefix(l, "stdout ") })
	want := []string{"idle", "busy", "accepted prompt next_step receipt=true", "consumed prompt",
		"accepted steer-1 next_step receipt=true", "consumed steer-1", "turn_end", "idle"}
	if !slices.Equal(got, want) {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	// Consumed before the command it arrived during completed: the
	// command's output delta (the one before its item/completed) is
	// relayed after.
	all := log.lines()
	consumed := slices.Index(all, "consumed steer-1")
	delta := slices.IndexFunc(all, func(l string) bool { return strings.HasPrefix(l, "relay codex.item/commandExecution/outputDelta") })
	if consumed < 0 || delta < consumed {
		t.Fatalf("steer consumed at %d, the command's output at %d: %q", consumed, delta, all)
	}
}
