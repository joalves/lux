package adapter

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/marcioapm/lux/internal/proto"
)

// Recorded from claude 2.1.280 (claude-line-uuid-2, -final-2,
// priority-now-1), with lux's uuids in place of the spike's.
func clLifecycle(uuid, state string) string {
	return `{"type":"command_lifecycle","command_uuid":"` + uuid + `","state":"` + state + `","uuid":"2c736942-063c-46df-9801-6f046829518c","session_id":"920ddc42-f98d-497e-af68-cfe9ae3997b0"}`
}

const (
	clInit       = `{"type":"system","subtype":"init","cwd":"/workspace","session_id":"920ddc42-f98d-497e-af68-cfe9ae3997b0","capabilities":["interrupt_receipt_v1","interrupt_cancel_queued_v1","msg_lifecycle_v1","mcp_read_resource_v1","mcp_tool_ui_meta_v1"],"claude_code_version":"2.1.280"}`
	clInitNoLife = `{"type":"system","subtype":"init","cwd":"/workspace","session_id":"920ddc42-f98d-497e-af68-cfe9ae3997b0","capabilities":["interrupt_receipt_v1"]}`
	clToolUse    = `{"type":"assistant","message":{"role":"assistant","content":[{"type":"tool_use","id":"toolu_01","name":"Bash","input":{"command":"sleep 20 && echo FIRST"}}]},"session_id":"920ddc42-f98d-497e-af68-cfe9ae3997b0"}`
	clToolResult = `{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_01","content":"FIRST"}]},"session_id":"920ddc42-f98d-497e-af68-cfe9ae3997b0"}`
	clResult     = `{"type":"result","subtype":"success","is_error":false,"num_turns":4,"stop_reason":"end_turn","terminal_reason":"completed","result":"DONE","queued_turn_count":0,"usage":{"input_tokens":32,"output_tokens":537},"session_id":"920ddc42-f98d-497e-af68-cfe9ae3997b0"}`
)

// claudeStarted runs a Claude adapter whose first line is the prompt.
func claudeStarted(t *testing.T) (*Claude, *agentWire, *inputSink, string) {
	t.Helper()
	c := NewClaude()
	w, sink := startWire(t, c, proto.ShimConfig{Prompt: "Run `sleep 20 && echo FIRST`"})
	var line map[string]any
	select {
	case m := <-w.sent:
		for k, v := range m {
			if line == nil {
				line = map[string]any{}
			}
			line[k] = string(v)
		}
	case <-waitTimeout():
		t.Fatal("no prompt line")
	}
	uuid := strings.Trim(line["uuid"].(string), `"`)
	if uuid != claudeUUID("prompt") || line["priority"] != nil {
		t.Fatalf("prompt line %v", line)
	}
	return c, w, sink, uuid
}

// userLine returns the next user line's uuid, and fails on a priority.
func userLine(t *testing.T, w *agentWire) string {
	t.Helper()
	select {
	case m := <-w.sent:
		if _, ok := m["priority"]; ok || str(m, "type") != "user" {
			t.Fatalf("line %v", m)
		}
		return str(m, "uuid")
	case <-waitTimeout():
		t.Fatal("no user line")
	}
	return ""
}

func TestClaudeUUID(t *testing.T) {
	u := claudeUUID("req-1")
	if u != claudeUUID("req-1") || u == claudeUUID("req-2") || len(u) != 36 || u[14] != '5' || !strings.ContainsAny(u[19:20], "89ab") {
		t.Fatalf("uuid %s", u)
	}
}

// A steer folded into the running turn at the tool boundary: queued is
// accepted, started is consumed, and the Run goes idle after the one
// result.
func TestClaudeFoldedSteerGoesIdle(t *testing.T) {
	c, w, sink, prompt := claudeStarted(t)
	w.send(clLifecycle(prompt, "queued"))
	w.send(clLifecycle(prompt, "started"))
	w.send(clInit)
	w.send(clToolUse)
	c.Deliver(proto.Input{RequestID: "steer-1", Text: "Before anything else, run `echo STEER`"})
	steer := userLine(t, w)
	if steer != claudeUUID("steer-1") {
		t.Fatalf("steer uuid %s", steer)
	}
	w.send(clLifecycle(steer, "queued"))
	sink.wait(t, "accepted steer-1 next_step receipt=true")
	w.send(clToolResult)
	w.send(clLifecycle(steer, "started"))
	w.send(clLifecycle(steer, "completed"))
	w.send(clResult)
	w.send(clLifecycle(prompt, "completed"))
	checkLines(t, w, sink, "busy", "accepted prompt next_step receipt=true", "consumed prompt",
		"busy", "accepted steer-1 next_step receipt=true", "consumed steer-1", "turn_end", "idle")
}

// When the model's step ends the turn without a tool call, the queued
// line starts the next turn: idle only after its result.
func TestClaudeSteerAfterFinalStepIsNextTurn(t *testing.T) {
	c, w, sink, prompt := claudeStarted(t)
	w.send(clLifecycle(prompt, "queued"))
	w.send(clLifecycle(prompt, "started"))
	w.send(clInit)
	c.Deliver(proto.Input{RequestID: "s", Text: "Also run `echo STEER`"})
	steer := userLine(t, w)
	w.send(clLifecycle(steer, "queued"))
	w.send(strings.Replace(clResult, `"num_turns":4`, `"num_turns":1`, 1))
	w.send(clLifecycle(prompt, "completed"))
	w.send(clLifecycle(steer, "started"))
	w.send(clInit)
	w.send(strings.Replace(clResult, `"num_turns":4`, `"num_turns":2`, 1))
	w.send(clLifecycle(steer, "completed"))
	checkLines(t, w, sink, "busy", "accepted prompt next_step receipt=true", "consumed prompt",
		"busy", "accepted s next_step receipt=true", "turn_end", "consumed s", "turn_end", "idle")
}

// An interrupt cancels the lines still queued (interrupt_cancel_queued_v1).
// One lux had accepted and the agent had not read is written again (same
// request id, a new uuid) and consumed in the next turn; nothing fails.
// A line already read stays consumed.
func TestClaudeSteerCarriedPastInterrupt(t *testing.T) {
	c, w, sink, prompt := claudeStarted(t)
	w.send(clLifecycle(prompt, "queued"))
	w.send(clLifecycle(prompt, "started"))
	c.Deliver(proto.Input{RequestID: "s", Text: "x"})
	steer := userLine(t, w)
	w.send(clLifecycle(steer, "queued"))
	sink.wait(t, "accepted s")
	c.Deliver(proto.Input{RequestID: "int-1", Interrupt: true})
	select {
	case m := <-w.sent:
		if str(m, "type") != "control_request" {
			t.Fatalf("sent %v", m)
		}
	case <-waitTimeout():
		t.Fatal("no interrupt")
	}
	w.send(strings.Replace(clResult, `"completed"`, `"aborted_streaming"`, 1))
	w.send(clLifecycle(prompt, "cancelled"))
	w.send(clLifecycle(steer, "cancelled"))
	again := userLine(t, w)
	if again == steer || again != claudeUUID("s#1") {
		t.Fatalf("resent as %s", again)
	}
	w.send(clLifecycle(again, "queued"))
	w.send(clLifecycle(again, "started"))
	w.send(clResult)
	w.send(clLifecycle(again, "completed"))
	sink.wait(t, "accepted int-1 next_step receipt=false")
	checkCarried(t, w, sink, "s")
}

// claudeQueuedSteer starts a turn and queues the steer "s"; it returns the
// steer's uuid.
func claudeQueuedSteer(t *testing.T) (*Claude, *agentWire, *inputSink, string) {
	t.Helper()
	c, w, sink, prompt := claudeStarted(t)
	w.send(clLifecycle(prompt, "queued"))
	w.send(clLifecycle(prompt, "started"))
	c.Deliver(proto.Input{RequestID: "s", Text: "x"})
	steer := userLine(t, w)
	w.send(clLifecycle(steer, "queued"))
	sink.wait(t, "accepted s")
	return c, w, sink, steer
}

// failures is the sink's "failed <id>: ..." lines.
func failures(sink *inputSink, id string) []string {
	return slices.DeleteFunc(sink.lines(), func(l string) bool { return !strings.HasPrefix(l, "failed "+id+":") })
}

// checkFailures fails t unless request id id failed exactly with want, in
// order; no want means it never failed.
func checkFailures(t *testing.T, sink *inputSink, id string, want ...string) {
	t.Helper()
	if got := failures(sink, id); !slices.Equal(got, want) {
		t.Fatalf("%s failed %q, want %q", id, got, want)
	}
}

// When the Run is stopping, a cancelled or discarded unread line fails as
// unread because of the stop, once, and is not written again.
func TestClaudeCancelledLineFailsOnStop(t *testing.T) {
	for _, state := range []string{"discarded", "cancelled"} {
		t.Run(state, func(t *testing.T) {
			c, w, sink, steer := claudeQueuedSteer(t)
			c.mu.Lock()
			c.stopping = true // what Stop sets before its SIGINT
			c.mu.Unlock()
			w.send(strings.Replace(clResult, `"completed"`, `"aborted_streaming"`, 1))
			w.send(clLifecycle(steer, state))
			sink.wait(t, "failed s: ")
			w.exit()
			checkFailures(t, sink, "s", "failed s: the Run stopped before the agent read it")
			if rest := w.rest(); len(rest) != 0 {
				t.Fatalf("%d lines written after the stop", len(rest))
			}
		})
	}
}

// On a live Run, a line is written again claudeMaxResends times; the next
// cancel fails it with a reason saying so, not as a stop.
func TestClaudeLineCancelledTooOftenFails(t *testing.T) {
	c, w, sink, steer := claudeQueuedSteer(t)
	steer = cancelUntilLastResend(t, w, steer)
	w.send(clLifecycle(steer, "cancelled"))
	sink.wait(t, "failed s: ")
	// The limit is per line: another line cancelled once is written again.
	c.Deliver(proto.Input{RequestID: "t", Text: "y"})
	other := userLine(t, w)
	w.send(clLifecycle(other, "queued"))
	sink.wait(t, "accepted t")
	w.send(clLifecycle(other, "cancelled"))
	again := userLine(t, w)
	if again != claudeUUID("t#1") {
		t.Fatalf("t resent as %s", again)
	}
	w.send(clLifecycle(again, "started"))
	sink.wait(t, "consumed t")
	w.exit()
	checkFailures(t, sink, "s", fmt.Sprintf("failed s: claude: the message was cancelled %d times by interrupts", claudeMaxResends+1))
	checkFailures(t, sink, "t")
	if rest := w.rest(); len(rest) != 0 {
		t.Fatalf("%d lines written after the limit", len(rest))
	}
}

// cancelUntilLastResend cancels steer claudeMaxResends times, checking each
// copy is written again under its own uuid; it returns the last copy's.
func cancelUntilLastResend(t *testing.T, w *agentWire, steer string) string {
	t.Helper()
	for i := 1; i <= claudeMaxResends; i++ {
		w.send(clLifecycle(steer, "cancelled"))
		steer = userLine(t, w)
		if steer != claudeUUID(fmt.Sprintf("s#%d", i)) {
			t.Fatalf("resend %d as %s", i, steer)
		}
		w.send(clLifecycle(steer, "queued"))
	}
	return steer
}

// A Run that starts stopping once a line used up its resends fails it as
// unread by the stop, not as cancelled too often: the stop decides.
func TestClaudeLinePastItsResendsFailsAsAStopWhileStopping(t *testing.T) {
	c, w, sink, steer := claudeQueuedSteer(t)
	steer = cancelUntilLastResend(t, w, steer)
	c.mu.Lock()
	c.stopping = true // what Stop sets before its SIGINT
	c.mu.Unlock()
	w.send(clLifecycle(steer, "cancelled"))
	sink.wait(t, "failed s: ")
	w.exit()
	checkFailures(t, sink, "s", "failed s: the Run stopped before the agent read it")
}

// A copy that cannot be written (the agent's stdin is gone) fails with the
// write error, not with a reason a consumer reads as a stop.
func TestClaudeLineWhoseCopyCannotBeWrittenFailsWithTheWriteError(t *testing.T) {
	_, w, sink, steer := claudeQueuedSteer(t)
	w.inPipe.Close()
	w.send(clLifecycle(steer, "cancelled"))
	sink.wait(t, "failed s: ")
	got := failures(sink, "s")
	if len(got) != 1 || strings.Contains(got[0], "the message was") || strings.Contains(got[0], "stopped before") {
		t.Fatalf("failed %q, want the write error", got)
	}
}

// A line Claude Code refuses fails with that reason, Run stopping or not.
func TestClaudeRefusedLineFails(t *testing.T) {
	for _, stopping := range []bool{false, true} {
		t.Run(fmt.Sprint("stopping=", stopping), func(t *testing.T) {
			c, w, sink, steer := claudeQueuedSteer(t)
			c.mu.Lock()
			c.stopping = stopping
			c.mu.Unlock()
			w.send(clLifecycle(steer, "refused"))
			sink.wait(t, "failed s: ")
			w.exit()
			checkFailures(t, sink, "s", "failed s: claude: the message was refused")
		})
	}
}

// A Claude Code without msg_lifecycle_v1: accepted as written, no
// receipt, busy from each line to a result.
func TestClaudeWithoutLifecycle(t *testing.T) {
	_, w, sink, _ := claudeStarted(t)
	w.send(clInitNoLife)
	sink.wait(t, "accepted prompt next_step receipt=false")
	w.send(clResult)
	checkLines(t, w, sink, "busy", "accepted prompt next_step receipt=false", "turn_end", "idle")
}

// Stop is SIGINT: Claude Code ends the turn with an aborted result and
// exits, with no lifecycle frame for a line still queued. That line fails,
// once; the line already read stays consumed.
func TestClaudeQueuedLineFailsWhenTheAgentExits(t *testing.T) {
	c, w, sink, prompt := claudeStarted(t)
	w.send(clLifecycle(prompt, "queued"))
	w.send(clLifecycle(prompt, "started"))
	c.Deliver(proto.Input{RequestID: "s", Text: "x"})
	steer := userLine(t, w)
	w.send(clLifecycle(steer, "queued"))
	sink.wait(t, "accepted s")
	c.mu.Lock()
	c.stopping = true // what Stop sets before its SIGINT
	c.mu.Unlock()
	w.send(strings.Replace(clResult, `"completed"`, `"aborted_streaming"`, 1))
	sink.wait(t, "turn_end")
	w.exit()
	n := 0
	for _, l := range sink.lines() {
		if strings.HasPrefix(l, "failed prompt") {
			t.Fatalf("the line read was failed: %q", sink.lines())
		}
		if l == "failed s: the Run stopped before the agent read it" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("queued line failed %d times: %q", n, sink.lines())
	}
}

// testdataLines is testdata/name's lines.
func testdataLines(t *testing.T, name string) []string {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

// clCompact is what claude 2.1.207 writes for a /compact
// (testdata/claude-2.1.207-compact.jsonl): compact_boundary, the summary
// as a synthetic user line, then the command's output.
func clCompact(t *testing.T) []string {
	t.Helper()
	return testdataLines(t, "claude-2.1.207-compact.jsonl")
}

// clCompactSummary is the content of clCompact's summary line.
func clCompactSummary(t *testing.T) string {
	t.Helper()
	var line struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal([]byte(clCompact(t)[1]), &line); err != nil {
		t.Fatal(err)
	}
	return line.Message.Content
}

// claudeEvents is inputSink logging each event's type, and each claude.*
// event's data, in order.
type claudeEvents struct{ *inputSink }

func (s claudeEvents) Event(typ string, data any) {
	if strings.HasPrefix(typ, "claude.") || typ == proto.EvWarning {
		b, _ := json.Marshal(data)
		s.add(typ + " " + string(b))
	}
	s.inputSink.Event(typ, data)
}

// A compaction is one lux.compacted, after the boundary and its summary
// line, with the boundary's trigger and token counts and the summary as
// Claude Code gave its model. The raw lines are still relayed.
func TestClaudeCompactionIsReported(t *testing.T) {
	log := &inputSink{}
	c := NewClaude()
	w := startWireSink(t, c, proto.ShimConfig{}, claudeEvents{log})
	w.send(clInit)
	lines := clCompact(t)
	for _, l := range lines {
		w.send(l)
	}
	w.send(clResult)
	log.wait(t, "turn_end")
	w.exit()
	summary := clCompactSummary(t)
	want, _ := json.Marshal(proto.Compaction{SessionID: "4238a343-9196-4242-a5d3-c8ccd4d1ed94", Trigger: "manual",
		PreTokens: ptr(int64(36663)), PostTokens: ptr(int64(972)), Summary: summary})
	if got := log.compactions(); !slices.Equal(got, []string{"compacted " + string(want)}) {
		t.Fatalf("got %q", got)
	}
	var relayed []string
	for _, l := range log.lines() {
		if typ, _, ok := strings.Cut(l, " "); ok && strings.HasPrefix(typ, "claude.") && typ != "claude.turn_end" {
			relayed = append(relayed, typ)
		}
	}
	if want := []string{"claude.system", "claude.system", "claude.user", "claude.user", "claude.result"}; !slices.Equal(relayed, want) {
		t.Fatalf("relayed %q, want %q", relayed, want)
	}
	// The record directly follows the boundary's relay, read with the
	// summary line, which is relayed right after it.
	l := log.lines()
	at := slices.Index(l, "compacted "+string(want))
	if at < 1 || !strings.Contains(l[at-1], `"subtype":"compact_boundary"`) ||
		at+1 >= len(l) || !strings.HasPrefix(l[at+1], "claude.user ") || !strings.Contains(l[at+1], `"isSynthetic":true`) {
		t.Fatalf("record not between the boundary and the summary line: %q", l)
	}
	if !strings.Contains(summary, "PERIWINKLE") {
		t.Fatalf("testdata summary %q", summary)
	}
}

// A boundary its summary line does not follow is still reported, without
// a summary, directly after the boundary's relay, then a warning.
func TestClaudeCompactionWithoutSummary(t *testing.T) {
	log := &inputSink{}
	c := NewClaude()
	w := startWireSink(t, c, proto.ShimConfig{}, claudeEvents{log})
	w.send(clInit)
	w.send(strings.Replace(clCompact(t)[0], `"manual"`, `"auto"`, 1))
	w.send(clResult)
	log.wait(t, "turn_end")
	w.exit()
	want, _ := json.Marshal(proto.Compaction{SessionID: "4238a343-9196-4242-a5d3-c8ccd4d1ed94", Trigger: "auto",
		PreTokens: ptr(int64(36663)), PostTokens: ptr(int64(972))})
	if got := log.compactions(); !slices.Equal(got, []string{"compacted " + string(want)}) {
		t.Fatalf("got %q", got)
	}
	l := log.lines()
	at := slices.Index(l, "compacted "+string(want))
	if at < 1 || !strings.Contains(l[at-1], `"subtype":"compact_boundary"`) || at+1 >= len(l) ||
		l[at+1] != `lux.warning {"message":"claude: compacted, but no summary line followed its compact_boundary"}` {
		t.Fatalf("not boundary, record, warning: %q", l)
	}
}

func ptr[T any](v T) *T { return &v }

// The summary is the user line whose uuid is the boundary's anchor_uuid
// (or, with no anchor, a synthetic one), with lines of other types
// relayed before it; any other line, or the end of output, means none.
func TestClaudeCompactionSummaryLine(t *testing.T) {
	cl, summary := clCompact(t), clCompactSummary(t)
	const status = `{"type":"system","subtype":"status","status":"compacting","session_id":"4238a343-9196-4242-a5d3-c8ccd4d1ed94"}`
	for _, tc := range []struct {
		name  string
		lines []string
		exit  bool
		// summary: the record carries it; else it has none, and a warning
		// follows it.
		summary bool
		// before: the relay right before the record.
		before string
	}{
		// The /compact replay line (string content, not the anchor) is not
		// the summary.
		{"replay line first", []string{cl[0], cl[2], clResult}, false, false, `"subtype":"compact_boundary"`},
		{"no anchor", []string{strings.Replace(cl[0], `"anchor_uuid":"5ed60a81-a8d3-43cc-a453-ff6dba87b048",`, "", 1), cl[1], clResult},
			false, true, `"subtype":"compact_boundary"`},
		{"status line between", []string{cl[0], status, cl[1], clResult}, false, true, `"subtype":"status"`},
		{"boundary then exit", []string{cl[0]}, true, false, `"subtype":"compact_boundary"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &inputSink{}
			w := startWireSink(t, NewClaude(), proto.ShimConfig{}, claudeEvents{log})
			w.send(clInit)
			for _, l := range tc.lines {
				w.send(l)
			}
			if !tc.exit {
				log.wait(t, "turn_end")
			}
			w.exit()
			got := log.compactions()
			if len(got) != 1 {
				t.Fatalf("got %q", got)
			}
			var c proto.Compaction
			_ = json.Unmarshal([]byte(strings.TrimPrefix(got[0], "compacted ")), &c)
			if want := map[bool]string{true: summary}[tc.summary]; c.Summary != want {
				t.Fatalf("summary %.80q, want %.80q", c.Summary, want)
			}
			l := log.lines()
			at := slices.Index(l, got[0])
			if at < 1 || !strings.Contains(l[at-1], tc.before) {
				t.Fatalf("not after %s: %q", tc.before, l)
			}
			warning := `lux.warning {"message":"claude: compacted, but no summary line followed its compact_boundary"}`
			if tc.summary == (at+1 < len(l) && l[at+1] == warning) || tc.summary == log.has("lux.warning") {
				t.Fatalf("warning: %q", l)
			}
		})
	}
}

// claude 2.1.353 (testdata/claude-2.1.353-interrupt.jsonl, by running):
// the prompt's lifecycle frames come before system/init, every turn
// starts with another system/init, and an interrupt during a tool no longer
// cancels a line queued behind the turn: control_response lists it in
// still_queued, the turn ends aborted_tools, and the line starts right
// after as the next turn. lux reads it: the steer is consumed once, in the
// next turn, never written again, and the Run is idle only after that
// turn's result.
func TestClaude2_1_353InterruptKeepsQueuedLine(t *testing.T) {
	r := strings.NewReplacer("PROMPT-UUID", claudeUUID("prompt"), "STEER-UUID", claudeUUID("steer-1"))
	lines := testdataLines(t, "claude-2.1.353-interrupt.jsonl")
	for i := range lines {
		lines[i] = r.Replace(lines[i])
	}
	c, w, sink, _ := claudeStarted(t)
	at := func(pred func(m map[string]any) bool) int {
		for i, l := range lines {
			var m map[string]any
			_ = json.Unmarshal([]byte(l), &m)
			if pred(m) {
				return i
			}
		}
		t.Fatal("capture line not found")
		return -1
	}
	steerQueued := at(func(m map[string]any) bool {
		return m["state"] == "queued" && m["command_uuid"] == claudeUUID("steer-1")
	})
	for _, l := range lines[:steerQueued] {
		w.send(l)
	}
	c.Deliver(proto.Input{RequestID: "steer-1", Text: "Reply with just the word PEAR."})
	if got := userLine(t, w); got != claudeUUID("steer-1") {
		t.Fatalf("steer uuid %s", got)
	}
	w.send(lines[steerQueued])
	sink.wait(t, "accepted steer-1 next_step receipt=true")
	if err := c.Interrupt(); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-w.sent:
		if str(m, "type") != "control_request" {
			t.Fatalf("sent %v, want the interrupt", m)
		}
	case <-waitTimeout():
		t.Fatal("no interrupt written")
	}
	for _, l := range lines[steerQueued+1:] {
		w.send(l)
	}
	checkLines(t, w, sink, "busy", "accepted prompt next_step receipt=true", "consumed prompt",
		"busy", "accepted steer-1 next_step receipt=true", "turn_end", "consumed steer-1", "turn_end", "idle")
	if rest := w.rest(); len(rest) != 0 {
		t.Fatalf("written after the capture: %v (a resend?)", rest)
	}
}
