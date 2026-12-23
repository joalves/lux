package adapter

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
)

// The agy adapter's own behaviour, against a scripted agent sending what
// agy 1.6.1 sends (docs/agent-protocols.md, "Antigravity CLI (agy)";
// testdata/agy-1.6.1-*.ndjson are recorded runs).

const agySession = "0ad662cf-13da-489f-809d-a7817306436d"

// agyInit is agy 1.6.1's initialize result, trimmed to what lux reads.
const agyInit = `{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"promptCapabilities":{"image":true,"audio":true,"embeddedContext":true},` +
	`"mcpCapabilities":{"http":true},"_meta":{"antigravity":{"turnUsage":true}}},"agentInfo":{"name":"Antigravity ACP Server","version":"1.6.1"}}`

// agySink is eventSink keeping streamed chunks as events too.
type agySink struct{ eventSink }

func (s *agySink) Stream(typ, _, text string, wrap func(string) any) { s.Event(typ, wrap(text)) }

// agyHandshake answers initialize and session/new as agy 1.6.1 does.
func agyHandshake(t *testing.T, w *agentWire) {
	t.Helper()
	id, _ := w.next("initialize")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":` + agyInit + `}`)
	id, _ = w.next("session/new")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"sessionId":"` + agySession + `"}}`)
}

// agyStarted runs the agy adapter with a first prompt through initialize,
// session/new and that prompt's session/prompt, whose id it returns.
func agyStarted(t *testing.T, cfg proto.ShimConfig) (*Agy, *agentWire, *agySink, string) {
	t.Helper()
	g, sink := NewAgy(), &agySink{}
	w := startWireSink(t, g, cfg, sink)
	agyHandshake(t, w)
	id, _ := w.next("session/prompt")
	sink.wait(t, "accepted prompt")
	return g, w, sink, id
}

func agyUpdate(u string) string {
	return `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"` + agySession + `","update":` + u + `}}`
}

// agyToolCall is the start of agy's run_command tool call: a model step.
func agyToolCall(id, command string) string {
	return agyUpdate(`{"sessionUpdate":"tool_call","toolCallId":"` + id + `","name":"run_command","status":"in_progress","kind":"execute","title":"` + command + `","rawInput":{"CommandLine":"` + command + `"}}`)
}

func agyChunk(kind, step, text string) string {
	return agyUpdate(`{"sessionUpdate":"` + kind + `","content":{"type":"text","text":"` + text + `"},"messageId":"` + step + `"}`)
}

const agyUsage = `"usage":{"inputTokens":2191,"outputTokens":232,"cachedReadTokens":20680,"cachedWriteTokens":0,"thoughtTokens":119,"totalTokens":23103}`

// waitEvent polls until the sink has an event with want in it: the adapter
// has read the agent's updates up to it.
func (s *eventSink) waitEvent(t *testing.T, want string) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !strings.Contains(s.all(), want); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("no %q in events:\n%s", want, s.all())
		}
	}
}

// turnEnds are the sink's acp.turn_end events' data.
func (s *eventSink) turnEnds() []string {
	var out []string
	for _, e := range strings.Split(s.all(), "\n") {
		if d, ok := strings.CutPrefix(e, "acp.turn_end "); ok {
			out = append(out, d)
		}
	}
	return out
}

// Input sent during a turn goes at once as a second session/prompt, which
// agy joins to the running turn: accepted as read at the next step, with no
// receipt. agy answers the first prompt end_turn as soon as the second
// comes, and the second when the turn ends: one turn end, carrying the
// second's stop reason and usage, then idle.
func TestAgySteerJoinsTheRunningTurn(t *testing.T) {
	g, w, sink, first := agyStarted(t, proto.ShimConfig{Prompt: "sleep then FIRST"})
	w.send(agyToolCall("tc1", "sleep 10; echo slept"))
	g.Deliver(proto.Input{RequestID: "s1", Text: "append BANANA"})
	steer, p := w.next("session/prompt")
	if !strings.Contains(string(p["prompt"]), "append BANANA") {
		t.Fatalf("steer prompt %s", p["prompt"])
	}
	sink.wait(t, "accepted s1 next_step receipt=false")
	// agy's answers: the superseded prompt at once (with the usage so far),
	// the newest at the turn's end.
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn","usage":{"inputTokens":10993,"outputTokens":297,"totalTokens":11290}},"id":` + first + `}`)
	w.none()
	if l := sink.lines(); slices.Contains(l, "turn_end") || l[len(l)-1] == "idle" {
		t.Fatalf("the turn ended with a prompt of it unanswered: %q", sink.lines())
	}
	w.send(agyChunk("agent_message_chunk", "step-7", "FIRST BANANA"))
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn",` + agyUsage + `},"id":` + steer + `}`)
	sink.waitLast(t, "idle")
	ends := sink.turnEnds()
	if len(ends) != 1 || !strings.Contains(ends[0], `"totalTokens":23103`) {
		t.Fatalf("turn ends %q", ends)
	}
	w.exit()
}

// The turn's result is its newest prompt's, also when lux reads agy's
// answers in another order: after an interrupt, agy answers the superseded
// prompt end_turn and the newest cancelled; the turn ended cancelled.
func TestAgyTurnEndIsTheNewestPromptsResult(t *testing.T) {
	g, w, sink, first := agyStarted(t, proto.ShimConfig{Prompt: "sleep"})
	w.send(agyToolCall("tc1", "sleep 20"))
	g.Deliver(proto.Input{RequestID: "s1", Text: "remember MANGO"})
	steer, _ := w.next("session/prompt")
	sink.wait(t, "accepted s1")
	// A step after the steer: it is not sent again after the interrupt.
	w.send(agyChunk("agent_thought_chunk", "step-3", "the user wants MANGO remembered"))
	sink.waitEvent(t, "acp.agent_thought_chunk")
	if err := g.Interrupt(); err != nil {
		t.Fatal(err)
	}
	w.next("session/cancel")
	// The newest prompt's answer first, then the superseded one's.
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"cancelled"},"id":` + steer + `}`)
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn",` + agyUsage + `},"id":` + first + `}`)
	sink.waitLast(t, "idle")
	if ends := sink.turnEnds(); len(ends) != 1 || ends[0] != `{"stopReason":"cancelled"}` {
		t.Fatalf("turn ends %q", ends)
	}
	w.exit()
}

// "Interrupt now": a steer sent while a tool runs, then an interrupt before
// agy began another model step. agy keeps the steer in the conversation
// unread and runs nothing; lux sends it again as the next turn, under its
// request id, accepted once and never failed.
func TestAgyInterruptCarriesAnUnreadSteer(t *testing.T) {
	g, w, sink, first := agyStarted(t, proto.ShimConfig{Prompt: "sleep 20"})
	w.send(agyChunk("agent_thought_chunk", "step-1", "I will run it"))
	w.send(agyToolCall("tc1", "sleep 20 && echo FIRST"))
	sink.waitEvent(t, `"toolCallId":"tc1"`)
	g.Deliver(proto.Input{RequestID: "carry-1", Text: "just run echo STEER"})
	steer, _ := w.next("session/prompt")
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn",` + agyUsage + `},"id":` + first + `}`)
	g.Deliver(proto.Input{RequestID: "interrupt-1", Interrupt: true})
	w.next("session/cancel")
	w.send(agyUpdate(`{"sessionUpdate":"tool_call_update","toolCallId":"tc1","status":"failed"}`))
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"cancelled"},"id":` + steer + `}`)
	again, p := w.next("session/prompt")
	if !strings.Contains(string(p["prompt"]), "just run echo STEER") {
		t.Fatalf("sent again: %s", p["prompt"])
	}
	w.send(agyToolCall("tc2", "echo STEER"))
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn",` + agyUsage + `},"id":` + again + `}`)
	sink.waitLast(t, "idle")
	w.exit()
	l := sink.lines()
	n := 0
	for _, x := range l {
		if strings.HasPrefix(x, "accepted carry-1 ") {
			n++
		}
		if strings.HasPrefix(x, "failed") {
			t.Fatalf("failed: %q", l)
		}
	}
	if n != 1 || len(sink.turnEnds()) != 2 {
		t.Fatalf("carried: %q", l)
	}
}

// A step's own tool call is not a new step: a steer sent while the step
// thinks, then that step's tool call (as in
// testdata/agy-1.6.1-steer-cancel.ndjson: thought chunks, then the
// tool_call), then an interrupt while the tool runs. No step began after
// the steer: agy keeps it unread, and lux sends it again.
func TestAgyStepsOwnToolCallIsNotANewStep(t *testing.T) {
	g, w, sink, first := agyStarted(t, proto.ShimConfig{Prompt: "sleep 20"})
	w.send(agyChunk("agent_thought_chunk", "step-1", "I will run it"))
	sink.waitEvent(t, "acp.agent_thought_chunk")
	g.Deliver(proto.Input{RequestID: "think-1", Text: "remember MANGO"})
	steer, _ := w.next("session/prompt")
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + first + `}`)
	w.send(agyToolCall("tc1", "sleep 20"))
	w.send(agyUpdate(`{"sessionUpdate":"tool_call_update","toolCallId":"tc1","status":"in_progress"}`))
	sink.waitEvent(t, `"toolCallId":"tc1"`)
	g.Deliver(proto.Input{RequestID: "int", Interrupt: true})
	w.next("session/cancel")
	w.send(agyUpdate(`{"sessionUpdate":"tool_call_update","toolCallId":"tc1","status":"failed"}`))
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"cancelled"},"id":` + steer + `}`)
	again, p := w.next("session/prompt")
	if !strings.Contains(string(p["prompt"]), "remember MANGO") {
		t.Fatalf("sent again: %s", p["prompt"])
	}
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + again + `}`)
	sink.waitLast(t, "idle")
	w.exit()
}

// After a step's tool call finished, the next step's tool call (streamed
// with nothing before it) is a step: a steer sent while the first tool ran
// may have been read by it, and is not sent again.
func TestAgyToolCallAfterAFinishedToolIsANewStep(t *testing.T) {
	g, w, sink, first := agyStarted(t, proto.ShimConfig{Prompt: "two tools"})
	w.send(agyToolCall("tc1", "sleep 5"))
	sink.waitEvent(t, `"toolCallId":"tc1"`)
	g.Deliver(proto.Input{RequestID: "s1", Text: "also X"})
	steer, _ := w.next("session/prompt")
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + first + `}`)
	w.send(agyUpdate(`{"sessionUpdate":"tool_call_update","toolCallId":"tc1","status":"completed"}`))
	w.send(agyToolCall("tc2", "echo X"))
	sink.waitEvent(t, `"toolCallId":"tc2"`)
	g.Deliver(proto.Input{RequestID: "int", Interrupt: true})
	w.next("session/cancel")
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"cancelled"},"id":` + steer + `}`)
	sink.waitLast(t, "idle")
	w.none()
	w.exit()
}

// A steer that comes after an interrupt's session/cancel and before agy
// answers it cancelled does not join the turn agy is cancelling (agy would
// start a turn for it, and lux would end both as one, end_turn): it waits
// behind the interrupt's input. The turn ends cancelled, and the next
// starts with the interrupt's input, then the steer.
func TestAgySteerAfterAnInterruptWaitsForTheNextTurn(t *testing.T) {
	for _, how := range []string{"deliver", "interrupt"} {
		t.Run(how, func(t *testing.T) {
			g, w, sink, first := agyStarted(t, proto.ShimConfig{Prompt: "sleep 20"})
			w.send(agyToolCall("tc1", "sleep 20"))
			sink.waitEvent(t, `"toolCallId":"tc1"`)
			if how == "deliver" {
				g.Deliver(proto.Input{RequestID: "int", Text: "do INTERRUPT", Interrupt: true})
			} else {
				if err := g.Interrupt(); err != nil {
					t.Fatal(err)
				}
			}
			w.next("session/cancel")
			g.Deliver(proto.Input{RequestID: "late", Text: "then LATE"})
			w.none()
			w.send(`{"jsonrpc":"2.0","result":{"stopReason":"cancelled"},"id":` + first + `}`)
			next, p := w.next("session/prompt")
			want := "then LATE"
			if how == "deliver" {
				want = "do INTERRUPT"
			}
			if !strings.Contains(string(p["prompt"]), want) {
				t.Fatalf("next turn's prompt %s, want %q", p["prompt"], want)
			}
			if ends := sink.turnEnds(); len(ends) != 1 || ends[0] != `{"stopReason":"cancelled"}` {
				t.Fatalf("turn ends %q", ends)
			}
			last := next
			if how == "deliver" {
				// The steer joins the interrupt's turn.
				id, p := w.next("session/prompt")
				if !strings.Contains(string(p["prompt"]), "then LATE") {
					t.Fatalf("steer %s", p["prompt"])
				}
				w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + next + `}`)
				last = id
			}
			w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + last + `}`)
			sink.waitLast(t, "idle")
			w.exit()
		})
	}
}

// A steer a model step may have read (one began after it was sent) is not
// sent again after an interrupt: agy has no receipt, and sending it twice
// would run it twice.
func TestAgyInterruptDoesNotResendASteerAStepMayHaveRead(t *testing.T) {
	g, w, sink, first := agyStarted(t, proto.ShimConfig{Prompt: "sleep"})
	w.send(agyToolCall("tc1", "sleep 5"))
	sink.waitEvent(t, `"toolCallId":"tc1"`)
	g.Deliver(proto.Input{RequestID: "s1", Text: "also echo X"})
	steer, _ := w.next("session/prompt")
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + first + `}`)
	// The step after the tool: it had the steer in context.
	w.send(agyChunk("agent_thought_chunk", "step-4", "the user also wants X"))
	sink.waitEvent(t, "acp.agent_thought_chunk")
	g.Deliver(proto.Input{RequestID: "int", Interrupt: true})
	w.next("session/cancel")
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"cancelled"},"id":` + steer + `}`)
	sink.waitLast(t, "idle")
	w.none()
	w.exit()
}

// After an interrupt, the carried steers and input that came after them
// reach agy in the order they came, each accepted once, also when agy ends
// the turn they start while they are joining it (it answers each prompt at
// once here).
func TestAgyCarriedSteersKeepTheirOrder(t *testing.T) {
	for i := range 20 {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			g, w, sink, first := agyStarted(t, proto.ShimConfig{Prompt: "sleep 20"})
			w.send(agyToolCall("tc1", "sleep 20"))
			sink.waitEvent(t, `"toolCallId":"tc1"`)
			g.Deliver(proto.Input{RequestID: "S1", Text: "steer S1"})
			s1, _ := w.next("session/prompt")
			g.Deliver(proto.Input{RequestID: "S2", Text: "steer S2"})
			s2, _ := w.next("session/prompt")
			g.Deliver(proto.Input{RequestID: "int", Interrupt: true})
			w.next("session/cancel")
			w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + first + `}`)
			w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + s1 + `}`)
			w.send(`{"jsonrpc":"2.0","result":{"stopReason":"cancelled"},"id":` + s2 + `}`)
			if i%2 == 1 {
				sink.waitEvent(t, "acp.turn_end")
			}
			g.Deliver(proto.Input{RequestID: "F", Text: "fresh F"})
			var order []string
			for _, want := range []string{"S1", "S2", "F"} {
				id, p := w.next("session/prompt")
				for _, x := range []string{"S1", "S2", "F"} {
					if strings.Contains(string(p["prompt"]), " "+x+`"`) {
						order = append(order, x)
					}
				}
				if order[len(order)-1] != want {
					t.Fatalf("wire order %q", order)
				}
				w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + id + `}`)
			}
			sink.waitLast(t, "idle")
			w.none()
			w.exit()
			for _, id := range []string{"S1", "S2", "F"} {
				n := 0
				for _, l := range sink.lines() {
					if strings.HasPrefix(l, "accepted "+id+" ") {
						n++
					}
					if strings.HasPrefix(l, "failed") {
						t.Fatalf("%q", sink.lines())
					}
				}
				if n != 1 {
					t.Fatalf("%s accepted %d times: %q", id, n, sink.lines())
				}
			}
		})
	}
}

// acceptGate blocks the acceptance of input id until gate closes.
type acceptGate struct {
	agySink
	id            string
	gate, blocked chan struct{}
	once          sync.Once
}

func (s *acceptGate) InputAccepted(in proto.Input, d Delivery) {
	if in.RequestID == s.id {
		s.once.Do(func() {
			close(s.blocked)
			<-s.gate
		})
	}
	s.agySink.InputAccepted(in, d)
}

// Input delivered as the next turn starts, after its first prompt is
// written and before what waited with it in the queue has joined it,
// reaches agy after what waited.
func TestAgyInputAsATurnStartsWaitsForTheQueue(t *testing.T) {
	g := NewAgy()
	sink := &acceptGate{id: "int", gate: make(chan struct{}), blocked: make(chan struct{})}
	w := startWireSink(t, g, proto.ShimConfig{Prompt: "sleep 20"}, sink)
	agyHandshake(t, w)
	first, _ := w.next("session/prompt")
	w.send(agyToolCall("tc1", "sleep 20"))
	sink.waitEvent(t, `"toolCallId":"tc1"`)
	g.Deliver(proto.Input{RequestID: "int", Text: "do I", Interrupt: true})
	w.next("session/cancel")
	g.Deliver(proto.Input{RequestID: "G", Text: "then G"})
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"cancelled"},"id":` + first + `}`)
	await(t, sink.blocked, "the next turn's first prompt accepted")
	// (Its acceptance would wait for the ledger, which the gate holds.)
	go g.Deliver(proto.Input{RequestID: "F", Text: "then F"})
	time.Sleep(50 * time.Millisecond) // let a writer that does not wait write
	close(sink.gate)
	var order []string
	for range 3 {
		_, p := w.next("session/prompt")
		for _, x := range []string{"I", "G", "F"} {
			if strings.Contains(string(p["prompt"]), " "+x+`"`) {
				order = append(order, x)
			}
		}
	}
	if !slices.Equal(order, []string{"I", "G", "F"}) {
		t.Fatalf("wire order %q", order)
	}
}

// Input that comes while the turn's last prompt has been answered and its
// end not yet handled starts the next turn: it is not sent as a steer into
// a turn agy has ended.
func TestAgyInputAsTheTurnEndsStartsTheNextTurn(t *testing.T) {
	g, w, sink, first := agyStarted(t, proto.ShimConfig{Prompt: "hi"})
	g.mu.Lock()
	g.inflight = 0 // the answer read, endTurn not yet run
	g.mu.Unlock()
	g.Deliver(proto.Input{RequestID: "late", Text: "next"})
	w.none()
	g.mu.Lock()
	g.inflight = 1
	g.mu.Unlock()
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + first + `}`)
	id, _ := w.next("session/prompt")
	sink.wait(t, "accepted late next_step")
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn"},"id":` + id + `}`)
	sink.waitLast(t, "idle")
	if len(sink.turnEnds()) != 2 {
		t.Fatalf("%q", sink.lines())
	}
	w.exit()
}

// agy stores session/new's mcpServers, header values included, in its
// conversation (on the state volume): the adapter sends none there, and
// gives them as an agy plugin's mcp_config.json on the secrets tmpfs.
func TestAgyMCPServersGoInAFileNotSessionNew(t *testing.T) {
	cfg := mcpConfig("agy", "acp")
	g := NewAgy()
	argv, err := g.Command(cfg)
	if err != nil || !slices.Equal(argv, []string{"agy", "acp"}) {
		t.Fatalf("argv %q %v", argv, err)
	}
	files := g.CredentialFiles(cfg, nil, "/home/agent")
	conf := files["/home/agent/.gemini/config/plugins/lux-mcp/mcp_config.json"]
	var got struct {
		MCPServers map[string]struct {
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(conf, &got); err != nil {
		t.Fatalf("%v: %q", err, files)
	}
	if s := got.MCPServers["tools"]; s.URL != "http://10.0.0.5:8080/mcp" || s.Headers["Authorization"] != mcpToken || got.MCPServers["open"].URL != "https://open.example/mcp" {
		t.Fatalf("config %s", conf)
	}
	if m := files["/home/agent/.gemini/config/plugins/lux-mcp/plugin.json"]; !strings.Contains(string(m), `"name":"lux-mcp"`) || len(files) != 2 {
		t.Fatalf("files %q", files)
	}
	if g.CredentialFiles(proto.ShimConfig{}, nil, "/home/agent") != nil {
		t.Fatal("files without MCP servers")
	}

	w := startWireSink(t, g, cfg, &eventSink{})
	id, _ := w.next("initialize")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":` + agyInit + `}`)
	_, p := w.next("session/new")
	if string(p["mcpServers"]) != "[]" {
		t.Fatalf("session/new mcpServers %s", p["mcpServers"])
	}
}

// agy asks permission for run_command and MCP tools with request ids that
// are strings; lux allows once, answering under the same id.
func TestAgyPermissionAllowedOnce(t *testing.T) {
	_, w, sink, _ := agyStarted(t, proto.ShimConfig{Prompt: "run it"})
	w.send(`{"jsonrpc":"2.0","method":"session/request_permission","params":{"sessionId":"` + agySession + `","toolCall":{"toolCallId":"tc1","name":"run_command","status":"pending","kind":"execute"},` +
		`"options":[{"optionId":"allow","name":"Allow","kind":"allow_once"},{"optionId":"deny","name":"Deny","kind":"reject_once"}]},"id":"1"}`)
	select {
	case m := <-w.sent:
		if string(m["id"]) != `"1"` || !strings.Contains(string(m["result"]), `"optionId":"allow"`) {
			t.Fatalf("answer %s %s", m["id"], m["result"])
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no answer")
	}
	sink.waitEvent(t, "acp.permission")
}

// agyReplay drives the agy adapter with a recorded agy 1.6.1 run
// (testdata/agy-1.6.1-<name>.ndjson: what the probe client sent, ">", and
// what agy answered, "<"): the first prompt is the Run's; each later
// session/prompt is delivered as a steer with the same text (request ids
// s1, s2, …) once the adapter has read what agy sent before it; a
// session/cancel is an interrupt. agy's lines are sent as recorded (lux
// numbers its requests as the probe did). It stops at the first line the
// probe sent after the cancel, and returns the sink.
func agyReplay(t *testing.T, name string) (*agySink, *agentWire) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "agy-1.6.1-"+name+".ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	type line struct {
		Dir string `json:"dir"`
		Msg struct {
			Method string `json:"method"`
			Params struct {
				Prompt []struct {
					Text string `json:"text"`
				} `json:"prompt"`
			} `json:"params"`
		} `json:"msg"`
	}
	var g *Agy
	var w *agentWire
	var sink *agySink
	sent, prompts, cancelled := 0, 0, false
	for _, raw := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var l line
		if err := json.Unmarshal([]byte(raw), &l); err != nil {
			t.Fatal(err)
		}
		if l.Dir == "<" {
			var m map[string]json.RawMessage
			_ = json.Unmarshal([]byte(raw), &m)
			if _, ok := m["msg"]; ok {
				w.send(string(m["msg"]))
			}
			if bytes.Contains(m["msg"], []byte(`"method":"session/update"`)) {
				sent++
			}
			if bytes.Contains(m["msg"], []byte(`"method":"session/request_permission"`)) {
				// lux's answer: allowed once.
				select {
				case a := <-w.sent:
					if !bytes.Contains(a["result"], []byte(`"optionId":"allow"`)) {
						t.Fatalf("permission answered %s", a["result"])
					}
				case <-time.After(5 * time.Second):
					t.Fatal("permission not answered")
				}
				sent++ // its acp.permission event
			}
			continue
		}
		if cancelled {
			break
		}
		switch l.Msg.Method {
		case "initialize":
			g, sink = NewAgy(), &agySink{}
			w = startWireSink(t, g, proto.ShimConfig{Prompt: "replayed"}, sink)
			w.next("initialize")
		case "session/new":
			w.next("session/new")
		case "session/prompt":
			prompts++
			if prompts > 1 {
				// Every update agy sent so far is an event (or a chunk).
				for end := time.Now().Add(5 * time.Second); strings.Count(sink.all(), "\n")+1 < sent; time.Sleep(5 * time.Millisecond) {
					if time.Now().After(end) {
						t.Fatalf("%d of %d updates read", strings.Count(sink.all(), "\n")+1, sent)
					}
				}
				g.Deliver(proto.Input{RequestID: fmt.Sprintf("s%d", prompts-1), Text: l.Msg.Params.Prompt[0].Text})
			}
			w.next("session/prompt")
		case "session/cancel":
			if err := g.Interrupt(); err != nil {
				t.Fatal(err)
			}
			w.next("session/cancel")
			cancelled = true
		}
	}
	return sink, w
}

// agy 1.6.1, a steer sent while its run_command (sleep 10) runs: joined to
// the turn and read at the step after the tool (the reply is "FIRST
// BANANA"). agy answered the first prompt at once; lux reports one turn
// end, with the turn's usage (the second answer's), and idle after it.
func TestAgyReplaySteer(t *testing.T) {
	sink, w := agyReplay(t, "steer")
	sink.waitLast(t, "idle")
	w.exit()
	ends := sink.turnEnds()
	if len(ends) != 1 || !strings.Contains(ends[0], `"totalTokens":23103`) || !strings.Contains(ends[0], `"stopReason":"end_turn"`) {
		t.Fatalf("turn ends %q", ends)
	}
	want := []string{"accepted prompt next_step receipt=false", "accepted s1 next_step receipt=false", "turn_end", "idle"}
	got := slices.DeleteFunc(sink.lines(), func(l string) bool { return l == "busy" })
	if !slices.Equal(got[len(got)-4:], want) {
		t.Fatalf("got %q", sink.lines())
	}
}

// agy 1.6.1, two steers sent while its run_command (sleep 20) runs, then
// an interrupt before any step after them: agy ended the turn cancelled
// (its last prompt's answer) and ran neither. lux reports one cancelled
// turn end, and sends both steers again, in order, as the next turn: the
// first starts it, the second joins it.
func TestAgyReplaySteerCancel(t *testing.T) {
	sink, w := agyReplay(t, "steer-cancel")
	for _, want := range []string{"remember the word MANGO.", "remember the word LEMON too."} {
		_, p := w.next("session/prompt")
		if !strings.Contains(strings.ToLower(string(p["prompt"])), strings.ToLower(want)) {
			t.Fatalf("sent again %s, want %q", p["prompt"], want)
		}
	}
	if ends := sink.turnEnds(); len(ends) != 1 || ends[0] != `{"stopReason":"cancelled"}` {
		t.Fatalf("turn ends %q", ends)
	}
	// Busy throughout: the steers sent again keep the Run working.
	l := sink.lines()
	end := slices.Index(l, "turn_end")
	if slices.ContainsFunc(l, func(x string) bool { return strings.HasPrefix(x, "failed") }) || slices.Contains(l[end:], "idle") {
		t.Fatalf("%q", l)
	}
}

// fakeAgy runs `lux-fake acp --agy` (lux-fake speaking as agy 1.6.1) under
// the agy adapter, with a first prompt.
func fakeAgy(t *testing.T, prompt string) (*Agy, *agySink, func()) {
	t.Helper()
	return fakeAgyWith(t, proto.ShimConfig{Prompt: prompt}, t.TempDir())
}

// fakeAgyWith is fakeAgy with cfg (its command set here) and home.
func fakeAgyWith(t *testing.T, cfg proto.ShimConfig, home string) (*Agy, *agySink, func()) {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "lux-fake")
	if out, err := exec.Command("go", "build", "-o", bin, "github.com/marcioapm/lux/cmd/lux-fake").CombinedOutput(); err != nil {
		t.Fatalf("build lux-fake: %v\n%s", err, out)
	}
	g, sink := NewAgy(), &agySink{}
	cfg.Command, cfg.Workdir = []string{bin, "acp", "--agy"}, t.TempDir()
	argv, _ := g.Command(cfg)
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Env = append(os.Environ(), "HOME="+home)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ran := make(chan struct{})
	go func() {
		defer close(ran)
		_ = g.Run(t.Context(), &Process{Cmd: cmd, Stdin: stdin, Stdout: stdout, Stderr: stderr}, cfg, sink)
	}()
	stop := func() {
		_ = g.Stop()
		await(t, ran, "the adapter's return")
		_ = cmd.Wait()
	}
	return g, sink, stop
}

// Through lux-fake's agy variant: a steer during a shell tool runs in the
// same turn, after the tool, and the turn ends once.
func TestLuxFakeAgySteer(t *testing.T) {
	g, sink, stop := fakeAgy(t, "sh sleep 1 && echo FIRST\nsh echo SECOND")
	sink.waitEvent(t, `"CommandLine":"sleep 1 \u0026\u0026 echo FIRST"`)
	g.Deliver(proto.Input{RequestID: "mid-1", Text: "sh echo STEER"})
	sink.waitEvent(t, `"CommandLine":"echo STEER"`)
	sink.waitLast(t, "idle")
	stop()
	ev := sink.all()
	if first, steer, second := strings.Index(ev, `"title":"sleep 1`), strings.Index(ev, `"title":"echo STEER"`), strings.Index(ev, `"title":"echo SECOND"`); !(first < steer && steer < second) {
		t.Fatalf("order: %s", ev)
	}
	if n := len(sink.turnEnds()); n != 1 {
		t.Fatalf("%d turn ends: %q", n, sink.lines())
	}
	if !sink.has("accepted mid-1 next_step receipt=false") {
		t.Fatalf("%q", sink.lines())
	}
}

// Through lux-fake's agy variant: a steer, then an interrupt while the tool
// still runs. The interrupted turn ends cancelled; the steer runs as the
// next turn, once.
func TestLuxFakeAgyInterruptCarriesTheSteer(t *testing.T) {
	g, sink, stop := fakeAgy(t, "sh sleep 30 && echo FIRST")
	sink.waitEvent(t, `"CommandLine":"sleep 30`)
	g.Deliver(proto.Input{RequestID: "carry-1", Text: "sh echo STEER"})
	sink.wait(t, "accepted carry-1")
	g.Deliver(proto.Input{RequestID: "int", Interrupt: true})
	sink.waitEvent(t, `"CommandLine":"echo STEER"`)
	sink.waitLast(t, "idle")
	stop()
	ends := sink.turnEnds()
	if len(ends) != 2 || !strings.Contains(ends[0], `"cancelled"`) || strings.Count(sink.all(), `"title":"echo STEER"`) != 2 {
		t.Fatalf("turn ends %q; events:\n%s", ends, sink.all())
	}
	if slices.ContainsFunc(sink.lines(), func(l string) bool { return strings.HasPrefix(l, "failed") }) {
		t.Fatalf("%q", sink.lines())
	}
}

// Through lux-fake's agy variant: the MCP servers given as the plugin file
// CredentialFiles makes (placed as the shim places it, a link to a file
// elsewhere) are the ones the agent calls, with the header; session/new
// carries none.
func TestLuxFakeAgyMCPFromThePluginFile(t *testing.T) {
	var auth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var m struct {
			ID     *int   `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&m)
		auth = append(auth, r.Header.Get("Authorization"))
		if m.ID == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		res := `{}`
		if m.Method == "tools/call" {
			res = `{"content":[{"type":"text","text":"echo: hello"}]}`
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":%s}`, *m.ID, res)
	}))
	defer srv.Close()
	cfg := proto.ShimConfig{Prompt: "mcp-call tools echo hello", MCPServers: []spec.MCPServer{{Name: "tools", URL: srv.URL, Headers: []spec.MCPHeader{{Name: "Authorization", Secret: "MCP_TOKEN"}}}}}
	cfg.ResolveMCP(map[string]string{"MCP_TOKEN": mcpToken})
	home, secrets := t.TempDir(), t.TempDir()
	for path, content := range NewAgy().CredentialFiles(cfg, nil, home) {
		src := filepath.Join(secrets, filepath.Base(path))
		if err := os.WriteFile(src, content, 0o400); err != nil {
			t.Fatal(err)
		}
		_ = os.MkdirAll(filepath.Dir(path), 0o755)
		if err := os.Symlink(src, path); err != nil {
			t.Fatal(err)
		}
	}
	_, sink, stop := fakeAgyWith(t, cfg, home)
	sink.waitEvent(t, "echo: hello")
	sink.waitLast(t, "idle")
	stop()
	if len(auth) == 0 || slices.ContainsFunc(auth, func(a string) bool { return a != mcpToken }) {
		t.Fatalf("auth seen: %q", auth)
	}
}

// delivered runs f (a Deliver) and fails if it has not returned within a
// second: Deliver must not wait on the agent.
func delivered(t *testing.T, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Deliver blocked on the agent")
	}
}

// Deliver does not wait on the agent's stdin: input to a busy Run whose
// agent does not read (a turn-start write blocked) returns at once, for acp
// as for agy.
func TestACPDeliverDoesNotBlockOnAFullStdin(t *testing.T) {
	for _, name := range []string{"acp", "agy"} {
		t.Run(name, func(t *testing.T) {
			var ad Adapter = NewACP()
			if name == "agy" {
				ad = NewAgy()
			}
			gw := &gatedWriter{gate: make(chan struct{}), blocked: make(chan struct{})}
			w := startWireGated(t, ad, proto.ShimConfig{Prompt: "hi"}, &agySink{}, gw)
			agyHandshake(t, w)
			await(t, gw.blocked, "the turn-start write")
			delivered(t, func() { ad.Deliver(proto.Input{RequestID: "s1", Text: "more"}) })
			delivered(t, func() { ad.Deliver(proto.Input{RequestID: "s2", Text: "more"}) })
			close(gw.gate)
			w.next("session/prompt")
		})
	}
}

// gateSink blocks the first busy activity (a turn starting: agySendOne has
// numbered the turn's prompt and not yet written it) until gate closes.
type gateSink struct {
	agySink
	gate, blocked chan struct{}
	once          sync.Once
}

func (s *gateSink) Activity(idle bool) {
	if !idle {
		s.once.Do(func() {
			close(s.blocked)
			<-s.gate
		})
	}
	s.agySink.Activity(idle)
}

// A steer delivered after a turn's first prompt is numbered and before it
// is written reaches agy after it, under the next request id; the turn's
// result is the steer's (the newest prompt's).
func TestAgyPromptsReachAgyInTheOrderNumbered(t *testing.T) {
	g := NewAgy()
	sink := &gateSink{gate: make(chan struct{}), blocked: make(chan struct{})}
	w := startWireSink(t, g, proto.ShimConfig{Prompt: "FIRST"}, sink)
	agyHandshake(t, w)
	await(t, sink.blocked, "the turn starting")
	delivered(t, func() { g.Deliver(proto.Input{RequestID: "s1", Text: "STEER"}) })
	time.Sleep(50 * time.Millisecond) // let a writer that does not wait write
	close(sink.gate)
	first, p1 := w.next("session/prompt")
	steer, p2 := w.next("session/prompt")
	n1, _ := strconv.Atoi(first)
	n2, _ := strconv.Atoi(steer)
	if !strings.Contains(string(p1["prompt"]), "FIRST") || !strings.Contains(string(p2["prompt"]), "STEER") || n2 != n1+1 {
		t.Fatalf("wire order: %s %s, then %s %s", first, p1["prompt"], steer, p2["prompt"])
	}
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn","usage":{"totalTokens":1}},"id":` + first + `}`)
	w.send(`{"jsonrpc":"2.0","result":{"stopReason":"end_turn",` + agyUsage + `},"id":` + steer + `}`)
	sink.waitLast(t, "idle")
	if ends := sink.turnEnds(); len(ends) != 1 || !strings.Contains(ends[0], `"totalTokens":23103`) {
		t.Fatalf("turn ends %q", ends)
	}
	w.exit()
}

// Steers sent into the turn that may still be sent again (no step began
// after them) count against the pending budget with the queue; once a
// step begins they can no longer be, and no longer count.
func TestAgyJoinedSteersCountAgainstThePendingBudget(t *testing.T) {
	g, w, sink, _ := agyStarted(t, proto.ShimConfig{Prompt: "sleep 20"})
	w.send(agyToolCall("tc1", "sleep 20"))
	sink.waitEvent(t, `"toolCallId":"tc1"`)
	big := strings.Repeat("x", maxPendingSteerBytes/2+1)
	g.Deliver(proto.Input{RequestID: "s1", Text: big})
	w.next("session/prompt")
	sink.wait(t, "accepted s1")
	g.Deliver(proto.Input{RequestID: "s2", Text: big})
	sink.wait(t, "failed s2: "+errPendingSteersLimit)
	w.none()
	w.send(agyUpdate(`{"sessionUpdate":"tool_call_update","toolCallId":"tc1","status":"completed"}`))
	w.send(agyChunk("agent_thought_chunk", "step-2", "next"))
	sink.waitEvent(t, `"messageId":"step-2"`)
	g.Deliver(proto.Input{RequestID: "s3", Text: big})
	w.next("session/prompt")
	sink.wait(t, "accepted s3")
}

// A session/cancel from Interrupt or Deliver(Interrupt) is not written
// between agySendOne taking a prompt (the turn busy) and writing its
// session/prompt: agyWriteMu keeps the cancel after the prompt on the wire.
// The gate is the turn's busy activity, the one hook between the two (a
// gated stdin write would hold lineWriter's lock and order them anyway).
func TestAgyCancelIsNotWrittenBetweenAStepsTakeAndItsPrompt(t *testing.T) {
	for _, how := range []string{"interrupt", "deliver"} {
		t.Run(how, func(t *testing.T) {
			g := NewAgy()
			sink := &gateSink{gate: make(chan struct{}), blocked: make(chan struct{})}
			w := startWireSink(t, g, proto.ShimConfig{Prompt: "FIRST"}, sink)
			agyHandshake(t, w)
			await(t, sink.blocked, "the turn starting")
			done := make(chan struct{})
			go func() {
				defer close(done)
				if how == "interrupt" {
					if err := g.Interrupt(); err != nil {
						t.Errorf("Interrupt: %v", err)
					}
				} else {
					g.Deliver(proto.Input{RequestID: "int", Interrupt: true})
				}
			}()
			time.Sleep(50 * time.Millisecond) // let an unguarded cancel write first
			close(sink.gate)
			first, _ := w.next("session/prompt")
			w.next("session/cancel")
			await(t, done, "the interrupt's return")
			w.send(`{"jsonrpc":"2.0","result":{"stopReason":"cancelled"},"id":` + first + `}`)
			sink.waitLast(t, "idle")
			w.exit()
		})
	}
}
