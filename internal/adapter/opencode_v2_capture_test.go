package adapter

import (
	"bufio"
	"encoding/json"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

// Recorded OpenCode 2.6.4 sessions (testdata/opencode-2.6.4-*.ndjson,
// from tests/agent-probes/opencode_acp.py, paths and ids as recorded,
// configOptions trimmed): {"dir": "out"|"in", "msg": <JSON-RPC message>},
// out what the client sent, in what OpenCode sent.

// capturedAgent replays a capture's OpenCode side against the adapter:
// each response answers the adapter's request with the same method, in
// order; notifications and OpenCode's own requests go out as recorded,
// before the response that followed them. The adapter's own extra
// requests (none expected) fail the test.
type capturedAgent struct {
	t     *testing.T
	w     *agentWire
	steps []capStep
	// sent: the params of each request the adapter sent, by method (the
	// first); last: the latest.
	sent, last map[string]map[string]json.RawMessage
}

type capStep struct {
	out    bool
	method string
	id     json.RawMessage
	raw    json.RawMessage
}

func loadCapture(t *testing.T, name string) []capStep {
	t.Helper()
	f, err := os.Open("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var steps []capStep
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	for sc.Scan() {
		var l struct {
			Dir string          `json:"dir"`
			Msg json.RawMessage `json:"msg"`
		}
		if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
			t.Fatal(err)
		}
		var m struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.Unmarshal(l.Msg, &m)
		steps = append(steps, capStep{out: l.Dir == "out", method: m.Method, id: m.ID, raw: l.Msg})
	}
	return steps
}

// replay plays the capture: for each request the client sent in it, the
// adapter must send the same method (session/cancel too); OpenCode's side
// is written in the recorded order, with ids rewritten to the adapter's.
// skip lists client methods of the capture the adapter is not expected to
// send (the probe's own).
// after[method] runs once the answer to that request is written, so what
// the capture recorded after it comes after the adapter has handled it.
func (c *capturedAgent) replay(deliver, after map[string]func(), skip ...string) {
	c.t.Helper()
	ids := map[string]string{}     // capture id -> adapter id
	methods := map[string]string{} // capture id -> method
	for _, s := range c.steps {
		if s.out {
			if s.method == "" || slices.Contains(skip, s.method) {
				continue
			}
			if f := deliver[s.method]; f != nil {
				f()
			}
			id, params := c.w.next(s.method)
			if c.sent == nil {
				c.sent = map[string]map[string]json.RawMessage{}
			}
			if _, seen := c.sent[s.method]; !seen {
				c.sent[s.method] = params
			}
			if c.last == nil {
				c.last = map[string]map[string]json.RawMessage{}
			}
			c.last[s.method] = params
			if len(s.id) > 0 {
				ids[string(s.id)], methods[string(s.id)] = id, s.method
			}
			continue
		}
		if s.method == "" {
			id, ok := ids[string(s.id)]
			if !ok {
				continue // the answer to a request the adapter did not send
			}
			var m map[string]json.RawMessage
			_ = json.Unmarshal(s.raw, &m)
			m["id"] = json.RawMessage(id)
			b, _ := json.Marshal(m)
			c.w.send(string(b))
			if f := after[methods[string(s.id)]]; f != nil {
				f()
			}
			continue
		}
		c.w.send(string(s.raw))
	}
}

// The recorded handshake of 2.6.4 makes the adapter treat it as OpenCode
// 2: lux asks for compaction updates and child-session updates, opens the
// session, and a steer during the recorded tool call goes as
// _session/steering (accepted for the next step, no receipt); one turn
// end, then idle.
func TestOpenCode2CapturedSteer(t *testing.T) {
	a := NewOpenCode()
	w, sink := startWire(t, a, proto.ShimConfig{Prompt: "Use the bash tool to run `sleep 6; echo one`, then reply with just: finished", Workdir: "/workspace"})
	c := &capturedAgent{t: t, w: w, steps: loadCapture(t, "opencode-2.6.4-steer.ndjson")}
	c.replay(map[string]func(){
		"_session/steering": func() {
			a.Deliver(proto.Input{RequestID: "s1", Text: "Change of plan: instead of 'finished', reply with just: BANANA"})
		},
	}, map[string]func(){
		"_session/steering": func() { sink.wait(t, "accepted s1") },
	})
	sink.waitLast(t, "idle")
	caps := string(c.sent["initialize"]["clientCapabilities"])
	if !strings.Contains(caps, `"compaction":{}`) || !strings.Contains(caps, `"opencode/child-session-updates":true`) {
		t.Fatalf("clientCapabilities %s", caps)
	}
	l := sink.lines()
	if !slices.Contains(l, "accepted s1 next_step receipt=false") || count(l, "turn_end") != 1 || a.bus != nil {
		t.Fatalf("lines %q, bus %v", l, a.bus)
	}
	w.exit()
}

// The recorded compaction of 2.6.4 (compaction_update with its summary)
// is reported once, as lux.compacted with the whole summary.
func TestOpenCode2CapturedCompaction(t *testing.T) {
	a := NewOpenCode()
	w, sink := startWire(t, a, proto.ShimConfig{Prompt: "Remember the secret word: kiwi. Reply with just: ok", Workdir: "/workspace"})
	c := &capturedAgent{t: t, w: w, steps: loadCapture(t, "opencode-2.6.4-compaction.ndjson")}
	prompts := 0
	c.replay(map[string]func(){
		// The capture's second prompt: sent once the first turn has ended.
		"session/prompt": func() {
			if prompts++; prompts == 2 {
				sink.waitLast(t, "idle")
				a.Deliver(proto.Input{Text: "/compact"})
			}
		},
	}, nil)
	sink.waitLast(t, "idle")
	got := sink.compactions()
	if len(got) != 1 {
		t.Fatalf("compactions %q", got)
	}
	var comp proto.Compaction
	_ = json.Unmarshal([]byte(strings.TrimPrefix(got[0], "compacted ")), &comp)
	if comp.SessionID != "ses_d70ffa9d5ffe22Gt2kQZviOCma" || !strings.HasPrefix(comp.Summary, "## Objective") || !strings.HasSuffix(comp.Summary, "Secret word to remember: kiwi") {
		t.Fatalf("compaction %+v", comp)
	}
	w.exit()
}

// The recorded cancel of 2.6.4: a steer taken ("injected") during the
// shell tool, then an interrupt carrying text. The cancelled turn ends
// (its tool failed, stopReason cancelled), and the interrupt's text is the
// next session/prompt, which reads the unread steer with it: no empty
// prompt besides, nothing failed, two turn ends, idle.
func TestOpenCode2CapturedCancel(t *testing.T) {
	a := NewOpenCode()
	w, sink := startWire(t, a, proto.ShimConfig{Prompt: "Use bash to run `sleep 20; echo one`, then reply with just: finished", Workdir: "/workspace"})
	c := &capturedAgent{t: t, w: w, steps: loadCapture(t, "opencode-2.6.4-cancel.ndjson")}
	c.replay(map[string]func(){
		"_session/steering": func() { a.Deliver(proto.Input{RequestID: "s1", Text: "Also say BANANA at the end."}) },
		"session/cancel":    func() { a.Deliver(proto.Input{RequestID: "now", Interrupt: true, Text: "Reply with just: ok"}) },
	}, map[string]func(){
		"_session/steering": func() { sink.wait(t, "accepted s1") },
	})
	sink.waitLast(t, "idle")
	w.none()
	if p := string(c.last["session/prompt"]["prompt"]); !strings.Contains(p, `"text":"Reply with just: ok"`) {
		t.Fatalf("next prompt %s", p)
	}
	l := sink.lines()
	if count(l, "turn_end") != 2 || !slices.Contains(l, "accepted s1 next_step receipt=false") || slices.ContainsFunc(l, func(x string) bool { return strings.HasPrefix(x, "failed") }) {
		t.Fatalf("lines %q", l)
	}
	w.exit()
}

// v2Init is OpenCode 2.6.4's initialize result, as recorded.
const v2Init = `{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"mcpCapabilities":{"http":true,"sse":false},"promptCapabilities":{"embeddedContext":true,"image":true},"sessionCapabilities":{"additionalDirectories":{},"close":{},"delete":{},"fork":{},"list":{},"resume":{}},"_meta":{"opencode/child-session-updates":true}},"authMethods":[{"description":"Run ` + "`opencode auth login`" + ` in the terminal","name":"Login with opencode","id":"opencode-login"}],"_meta":{"steering":{"supported":true}},"agentInfo":{"name":"OpenCode","version":"2.6.4"}}`

// v2Started is an OpenCode 2 Run whose prompt's turn is running; it
// returns that prompt's request id.
func v2Started(t *testing.T) (*ACP, *agentWire, *inputSink, string) {
	t.Helper()
	a := NewOpenCode()
	w, sink := startWire(t, a, proto.ShimConfig{Prompt: "go", Workdir: "/workspace"})
	prompt := v2Open(w)
	sink.wait(t, "accepted prompt")
	return a, w, sink, prompt
}

// v2Open answers initialize as OpenCode 2 and session/new with ses_1; it
// returns the first session/prompt's request id.
func v2Open(w *agentWire) string {
	id, _ := w.next("initialize")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":` + v2Init + `}`)
	id, _ = w.next("session/new")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"sessionId":"ses_1"}}`)
	prompt, _ := w.next("session/prompt")
	return prompt
}

func v2End(w *agentWire, id, stop string) {
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"stopReason":"` + stop + `","_meta":{}}}`)
}

// A steer that finds the turn already over in OpenCode (promptRequired,
// though lux has not yet seen the turn's end) starts the next turn after
// it: one session/prompt with it, never a second prompt during the turn.
func TestOpenCode2SteerPromptRequiredGoesToTheNextTurn(t *testing.T) {
	a, w, sink, prompt := v2Started(t)
	a.Deliver(proto.Input{RequestID: "s1", Text: "more"})
	id, p := w.next("_session/steering")
	if str(p, "sessionId") != "ses_1" || !strings.Contains(string(p["prompt"]), `"text":"more"`) {
		t.Fatalf("steering %v", p)
	}
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"outcome":"promptRequired","reason":"noRunningTurn"}}`)
	w.none()
	v2End(w, prompt, "end_turn")
	next, p := w.next("session/prompt")
	if !strings.Contains(string(p["prompt"]), `"text":"more"`) {
		t.Fatalf("next prompt %v", p)
	}
	v2End(w, next, "end_turn")
	sink.waitLast(t, "idle")
	if l := sink.lines(); count(l, "turn_end") != 2 || count(l, "accepted s1 next_step receipt=false") != 1 {
		t.Fatalf("lines %q", l)
	}
	w.exit()
}

// A steer OpenCode took ("injected") as the turn ended, after lux saw the
// end: OpenCode holds it, so lux starts the next turn at once (an empty
// prompt) rather than going idle with it unread, and reports no idle
// in between.
func TestOpenCode2SteerInjectedAsTheTurnEndsIsRead(t *testing.T) {
	a, w, sink, prompt := v2Started(t)
	a.Deliver(proto.Input{RequestID: "s1", Text: "more"})
	id, _ := w.next("_session/steering")
	v2End(w, prompt, "end_turn")
	sink.wait(t, "turn_end")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"outcome":"injected"}}`)
	next, p := w.next("session/prompt")
	if string(p["prompt"]) != "[]" {
		t.Fatalf("flush prompt %s", p["prompt"])
	}
	v2End(w, next, "end_turn")
	sink.waitLast(t, "idle")
	// No idle between the turns: the steer was in flight as the first
	// ended (the first idle is the start's).
	if l := sink.lines(); count(l, "turn_end") != 2 || count(l, "idle") != 2 || !slices.Contains(l, "accepted s1 next_step receipt=false") {
		t.Fatalf("lines %q", l)
	}
	w.exit()
}

// A steer OpenCode answers "injected" after it wrote the turn's result
// (the result line first, then the answer) is for the next turn, even
// when the adapter handles the answer before the result: lux starts the
// next turn (an empty prompt) and is not idle in between.
func TestOpenCode2SteerInjectedAfterTheResultIsRead(t *testing.T) {
	a := NewOpenCode()
	hold, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	// The first turn's result is held once read, until the steer's answer
	// (written after it) has been handled.
	a.promptReadHook = func() { once.Do(func() { close(hold); <-release }) }
	w, sink := startWire(t, a, proto.ShimConfig{Prompt: "go", Workdir: "/workspace"})
	prompt := v2Open(w)
	sink.wait(t, "accepted prompt")
	a.Deliver(proto.Input{RequestID: "s1", Text: "more"})
	steer, _ := w.next("_session/steering")
	v2End(w, prompt, "end_turn")
	await(t, hold, "the turn's result read")
	w.send(`{"jsonrpc":"2.0","id":` + steer + `,"result":{"outcome":"injected"}}`)
	sink.wait(t, "accepted s1")
	close(release)
	next, p := w.next("session/prompt")
	if string(p["prompt"]) != "[]" {
		t.Fatalf("flush prompt %s", p["prompt"])
	}
	v2End(w, next, "end_turn")
	sink.waitLast(t, "idle")
	if l := sink.lines(); count(l, "turn_end") != 2 || count(l, "idle") != 2 {
		t.Fatalf("lines %q", l)
	}
	w.exit()
}

// A steering request OpenCode fails: the input is not lost, it starts the
// next turn, and a warning says why.
func TestOpenCode2SteerRefusedGoesToTheNextTurn(t *testing.T) {
	a := NewOpenCode()
	sink := &v2Sink{}
	w := startWireSink(t, a, proto.ShimConfig{Prompt: "go", Workdir: "/workspace"}, sink)
	prompt := v2Open(w)
	sink.wait(t, "accepted prompt")
	a.Deliver(proto.Input{RequestID: "s1", Text: "more"})
	id, _ := w.next("_session/steering")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32603,"message":"boom"}}`)
	w.none()
	v2End(w, prompt, "end_turn")
	next, p := w.next("session/prompt")
	if !strings.Contains(string(p["prompt"]), `"text":"more"`) {
		t.Fatalf("next prompt %v", p)
	}
	v2End(w, next, "end_turn")
	sink.waitLast(t, "idle")
	if l := sink.lines(); slices.ContainsFunc(l, func(x string) bool { return strings.HasPrefix(x, "failed") }) {
		t.Fatalf("lines %q", l)
	}
	if warns := sink.eventsOf(proto.EvWarning); len(warns) != 1 || !strings.Contains(warns[0], "_session/steering") || !strings.Contains(warns[0], "boom") {
		t.Fatalf("warnings %q", warns)
	}
	w.exit()
}

// A cancelled OpenCode 2 turn with no steer of lux's leaves nothing to
// read: no extra turn, idle.
func TestOpenCode2CancelWithoutSteerAddsNoTurn(t *testing.T) {
	a, w, sink, prompt := v2Started(t)
	_ = a.Interrupt()
	w.next("session/cancel")
	v2End(w, prompt, "cancelled")
	sink.waitLast(t, "idle")
	w.none()
	w.exit()
}

// gatedSink holds the first acp.turn_end in Event until release closes:
// the adapter has the turn's result and has not yet gone idle.
type gatedSink struct {
	inputSink
	once    sync.Once
	holding chan struct{}
	release chan struct{}
}

func (s *gatedSink) Event(typ string, v any) {
	if typ == "acp.turn_end" {
		s.once.Do(func() { close(s.holding); <-s.release })
	}
	s.inputSink.Event(typ, v)
}

// A steer that comes once the turn's result is in, before lux has gone
// idle: OpenCode would hold it for a next prompt, so lux does not send it
// as a steer; it is the next turn's prompt.
func TestOpenCode2SteerWhileTheTurnEndsStartsTheNext(t *testing.T) {
	a := NewOpenCode()
	sink := &gatedSink{holding: make(chan struct{}), release: make(chan struct{})}
	w := startWireSink(t, a, proto.ShimConfig{Prompt: "go", Workdir: "/workspace"}, sink)
	prompt := v2Open(w)
	v2End(w, prompt, "end_turn")
	await(t, sink.holding, "the turn end reported")
	a.Deliver(proto.Input{RequestID: "s1", Text: "more"})
	time.Sleep(100 * time.Millisecond) // the steer reaches the adapter's steer loop
	close(sink.release)
	next, p := w.next("session/prompt")
	if !strings.Contains(string(p["prompt"]), `"text":"more"`) {
		t.Fatalf("next prompt %s", p["prompt"])
	}
	v2End(w, next, "end_turn")
	sink.waitLast(t, "idle")
	if l := sink.lines(); count(l, "turn_end") != 2 || count(l, "accepted s1 next_step receipt=false") != 1 {
		t.Fatalf("lines %q", l)
	}
	w.exit()
}

// A steer taken while a message is streaming is still unread if only
// further chunks of that messageId arrive before cancel (a flush turn
// runs), and is read once a chunk of a new messageId arrives (no flush
// turn).
func TestOpenCode2MessageIDResetsInjected(t *testing.T) {
	chunk := func(w *agentWire, mid string) {
		w.send(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"ses_1","update":{"sessionUpdate":"agent_message_chunk","messageId":"` + mid + `","content":{"type":"text","text":"x"}}}}`)
	}
	for _, tc := range []struct {
		name, after string
		wantFlush   bool
	}{
		{"same", "m1", true},
		{"new", "m2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, w, sink, prompt := v2Started(t)
			chunk(w, "m1") // read before the steer's answer, which follows it
			a.Deliver(proto.Input{RequestID: "s1", Text: "more"})
			id, _ := w.next("_session/steering")
			w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"outcome":"injected"}}`)
			sink.wait(t, "accepted s1")
			chunk(w, tc.after)
			_ = a.Interrupt()
			w.next("session/cancel")
			v2End(w, prompt, "cancelled")
			if tc.wantFlush {
				next, p := w.next("session/prompt")
				if string(p["prompt"]) != "[]" {
					t.Fatalf("flush prompt %s", p["prompt"])
				}
				v2End(w, next, "end_turn")
			}
			sink.waitLast(t, "idle")
			w.none()
			w.exit()
		})
	}
}
