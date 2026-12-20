package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

const ocSession = "ses_f0d8b1671ffexBr8v2rWwmuXTt"

// ocStarted drives an ACP adapter through initialize, session/new and the
// first prompt's session/prompt; it returns that prompt's RPC id.
func ocStarted(t *testing.T, a *ACP) (*agentWire, *inputSink, string) {
	t.Helper()
	sink := &inputSink{}
	w, first := ocStartedOn(t, a, sink, sink)
	return w, sink, first
}

// ocStartedOn is ocStarted reporting to sink, whose log is log.
func ocStartedOn(t *testing.T, a *ACP, sink Sink, log *inputSink) (*agentWire, string) {
	t.Helper()
	w := startWireSink(t, a, proto.ShimConfig{Prompt: "Run `sleep 20 && echo FIRST`"}, sink)
	id, _ := w.next("initialize")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true},"agentInfo":{"name":"OpenCode","version":"1.18.31"}}}`)
	id, _ = w.next("session/new")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"sessionId":"` + ocSession + `"}}`)
	first, _ := w.next("session/prompt")
	log.wait(t, "accepted prompt")
	return w, first
}

// The result both prompts of a joined turn get (opencode-acp-prompt-1).
const ocResult = `"result":{"stopReason":"end_turn","usage":{"inputTokens":6,"outputTokens":5,"totalTokens":8380,"cachedReadTokens":8286,"cachedWriteTokens":83},"_meta":{}}`

// The result of a prompt whose turn was cancelled.
const ocCancelled = `"result":{"stopReason":"cancelled","_meta":{}}`

// resolve answers the adapter's session/prompt id with result.
func (w *agentWire) resolve(id, result string) {
	w.t.Helper()
	w.send(`{"jsonrpc":"2.0","id":` + id + `,` + result + `}`)
}

// checkLines waits for the log's last line, then ends the agent's process
// and waits for the adapter's Run to return (joining the adapter's own
// goroutines), and compares the complete log.
func checkLines(t *testing.T, w *agentWire, sink *inputSink, want ...string) {
	t.Helper()
	sink.waitLast(t, want[len(want)-1])
	w.exit()
	if got := sink.lines(); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// OpenCode without its HTTP server: a steer during a turn is sent at once
// as a second session/prompt, which OpenCode joins to the running loop.
// Both resolve together at the loop's end: one turn end, one idle.
func TestOpenCodeSteerJoinsTurnOverACP(t *testing.T) {
	a := NewOpenCode()
	w, sink, first := ocStarted(t, a)
	a.Deliver(proto.Input{RequestID: "steer-1", Text: "Before anything else, run `echo STEER`"})
	second, p := w.next("session/prompt")
	if str(p, "sessionId") != ocSession {
		t.Fatalf("params %v", p)
	}
	sink.wait(t, "accepted steer-1")
	w.resolve(first, ocResult)
	w.resolve(second, ocResult)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted steer-1 next_step receipt=false", "turn_end", "idle")
}

// Generic ACP keeps its queue: input during a turn is sent when the turn
// ends, and accepted only once its session/prompt is written.
func TestACPQueuesUntilTurnEnds(t *testing.T) {
	a := NewACP()
	w, sink, first := ocStarted(t, a)
	a.Deliver(proto.Input{RequestID: "later", Text: "x"})
	w.none()
	w.resolve(first, ocResult)
	second, _ := w.next("session/prompt")
	sink.wait(t, "accepted later next_turn receipt=false")
	w.resolve(second, ocResult)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_turn receipt=false", "turn_end",
		"busy", "accepted later next_turn receipt=false", "turn_end", "idle")
}

// An ACP prompt whose write fails is failed, never accepted.
func TestACPPromptNotWrittenFails(t *testing.T) {
	a := NewACP()
	w, sink, first := ocStarted(t, a)
	w.resolve(first, ocResult)
	sink.waitLast(t, "idle")
	a.rpc.lw.close()
	a.Deliver(proto.Input{RequestID: "lost", Text: "x"})
	sink.wait(t, "failed lost: process stdin is closed")
	if sink.has("accepted lost") {
		t.Fatalf("%q", sink.lines())
	}
}

// fakeBus is OpenCode's HTTP server as the adapter uses it: prompt_async
// stores a user message, emit publishes an event (and stores the assistant
// message it reports), and GET /session/{id}/message and /session/status
// answer from what is stored.
type fakeBus struct {
	srv    *httptest.Server
	mu     sync.Mutex
	events chan string
	posted []map[string]any
	status int
	// hold, if set, is waited on before prompt_async answers; holdN[n]
	// instead, for the nth.
	hold  chan struct{}
	holdN map[int]chan struct{}
	// stored: the session's messages; loop: OpenCode runs one.
	stored []map[string]string
	loop   bool
	// drop ends the open event stream.
	drop chan struct{}
	// streamEnded acknowledges that an admitted stream handler returned.
	streamEnded chan struct{}
	gets        int
	// statusFail: GET /session/status answers 500; statusGets counts
	// those GETs. statusQ, if set, gets each one as it arrives, with the
	// answer it took then, and it waits for its release.
	statusFail bool
	statusGets int
	statusQ    chan heldStatus
	// statusCode, if set, answers GET /session/status (after any hold).
	statusCode int
	// eventFail: GET /event answers 503.
	eventFail bool
	// dropParts: posted keeps no text, so a test can measure the adapter's
	// heap alone.
	dropParts bool
	// password, if set, is the Basic auth (user opencode) every request
	// must carry, as OpenCode's server with OPENCODE_SERVER_PASSWORD;
	// others get 401. authed and refused count both kinds; requests counts
	// every request by "METHOD path".
	password        string
	authed, refused int
	requests        map[string]int
	// deny, if set, is called (under mu) with each request that passed the
	// password check, as "METHOD path"; a non-zero status answers it.
	deny func(req string) int
	// whole: messages GET /session/{id}/message lists after stored, as
	// given (with their parts). messagesCode, if set, answers it instead;
	// messagesHang, if set, holds it until closed.
	whole        []any
	messagesCode int
	messagesHang chan struct{}
}

func newFakeBus(t *testing.T) *fakeBus {
	b := &fakeBus{events: make(chan string, 64), status: http.StatusNoContent, drop: make(chan struct{}, 1)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /event", func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		b.gets++
		fail, ended := b.eventFail, b.streamEnded
		b.mu.Unlock()
		if !fail && ended != nil {
			defer func() { ended <- struct{}{} }()
		}
		if fail {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"server.connected\",\"properties\":{}}\n\n")
		w.(http.Flusher).Flush()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-b.drop:
				return
			case e := <-b.events:
				fmt.Fprintf(w, "data: %s\n\n", e)
				w.(http.Flusher).Flush()
			}
		}
	})
	mux.HandleFunc("POST /session/{id}/prompt_async", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		body["session"] = r.PathValue("id")
		body["directory"] = r.Header.Get("x-opencode-directory")
		b.mu.Lock()
		b.posted = append(b.posted, body)
		if b.dropParts {
			delete(body, "parts")
		}
		st, hold := b.status, b.hold
		if h, ok := b.holdN[len(b.posted)-1]; ok {
			hold = h
		}
		if st/100 == 2 {
			// Stored, and joined to the running loop or starting one.
			id, _ := body["messageID"].(string)
			b.stored = append(b.stored, map[string]string{"id": id, "role": "user"})
			b.loop = true
		}
		b.mu.Unlock()
		if hold != nil {
			<-hold
		}
		w.WriteHeader(st)
	})
	mux.HandleFunc("GET /session/{id}/message", func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		var out []any
		for _, m := range b.stored {
			out = append(out, map[string]any{"info": map[string]string{"id": m["id"], "role": m["role"], "parentID": m["parentID"]}, "parts": []any{}})
		}
		out = append(out, b.whole...)
		code, hang := b.messagesCode, b.messagesHang
		b.mu.Unlock()
		// ?limit=N: the newest N, oldest first, as OpenCode pages.
		if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && n > 0 && n < len(out) {
			out = out[len(out)-n:]
		}
		if hang != nil {
			select {
			case <-hang:
			case <-r.Context().Done():
				return
			}
		}
		if code != 0 {
			http.Error(w, http.StatusText(code), code)
			return
		}
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("GET /session/status", func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		b.statusGets++
		q, loop, fail := b.statusQ, b.loop, b.statusFail
		b.mu.Unlock()
		if q != nil {
			h := heldStatus{busy: loop, release: make(chan struct{}), gone: r.Context().Done()}
			select {
			case q <- h:
			case <-r.Context().Done():
				return
			}
			select {
			case <-h.release:
			case <-r.Context().Done():
				return
			}
		}
		if fail {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		b.mu.Lock()
		code := b.statusCode
		b.mu.Unlock()
		if code != 0 {
			http.Error(w, http.StatusText(code), code)
			return
		}
		if loop {
			fmt.Fprintf(w, `{"%s":{"type":"busy"}}`, ocSession)
			return
		}
		fmt.Fprint(w, `{}`)
	})
	b.requests = map[string]int{}
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		req := r.Method + " " + r.URL.Path
		b.requests[req]++
		pw := b.password
		user, got, ok := r.BasicAuth()
		allowed := pw == "" || (ok && user == "opencode" && got == pw)
		code := http.StatusUnauthorized
		if allowed && b.deny != nil {
			if c := b.deny(req); c != 0 {
				allowed, code = false, c
			}
		}
		if pw != "" && allowed {
			b.authed++
		} else if !allowed && (code == http.StatusUnauthorized || code == http.StatusForbidden) {
			b.refused++
		}
		b.mu.Unlock()
		if !allowed {
			http.Error(w, http.StatusText(code), code)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(b.srv.Close)
	return b
}

// count is how many requests "METHOD path" the server has had.
func (b *fakeBus) count(req string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.requests[req]
}

func (b *fakeBus) port() int { return b.srv.Listener.Addr().(*net.TCPAddr).Port }

// answer stores a model step answering parent, as OpenCode does before it
// publishes it, under an id of OpenCode's own generator.
func (b *fakeBus) answer(parent string) string {
	b.mu.Lock()
	id := fmt.Sprintf("msg_%012x%014d", time.Now().UnixMilli()*0x1000&(1<<48-1), len(b.stored))
	b.stored = append(b.stored, map[string]string{"id": id, "role": "assistant", "parentID": parent})
	b.mu.Unlock()
	return assistant(parent)
}

func (b *fakeBus) setLoop(on bool) {
	b.mu.Lock()
	b.loop = on
	b.mu.Unlock()
}

// setStatus is the status prompt_async answers with.
func (b *fakeBus) setStatus(code int) {
	b.mu.Lock()
	b.status = code
	b.mu.Unlock()
}

func (b *fakeBus) setStatusFail(fail bool) {
	b.mu.Lock()
	b.statusFail = fail
	b.mu.Unlock()
}

// heldStatus is a GET /session/status waiting to answer busy (the loop as
// it was when the request arrived) until release closes; gone closes if
// the client gives up on it first.
type heldStatus struct {
	busy    bool
	release chan struct{}
	gone    <-chan struct{}
}

// pending fails if the client has given up on h.
func (h heldStatus) pending(t *testing.T, when string) {
	t.Helper()
	select {
	case <-h.gone:
		t.Fatalf("%s: the held status read was abandoned", when)
	default:
	}
}

// holdStatus makes each GET /session/status from now on wait for its
// release (nextStatus); off answers them at once again.
func (b *fakeBus) holdStatus(on bool) {
	b.mu.Lock()
	if on && b.statusQ == nil {
		b.statusQ = make(chan heldStatus)
	} else if !on {
		b.statusQ = nil
	}
	b.mu.Unlock()
}

// nextStatus is the next held GET /session/status, once it has arrived.
func (b *fakeBus) nextStatus(t *testing.T) heldStatus {
	t.Helper()
	b.mu.Lock()
	q := b.statusQ
	b.mu.Unlock()
	select {
	case h := <-q:
		return h
	case <-time.After(5 * time.Second):
		t.Fatal("no GET /session/status")
	}
	return heldStatus{}
}

// waitHandled waits until the adapter has applied or discarded every status
// read it dispatched.
func waitHandled(t *testing.T, a *ACP) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		a.actMu.Lock()
		n := a.statusReads
		a.actMu.Unlock()
		if n == 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%d status reads still in flight", n)
		}
	}
}

func (b *fakeBus) setEventFail(fail bool) {
	b.mu.Lock()
	b.eventFail = fail
	b.mu.Unlock()
}

// holdPosts makes every prompt_async wait for the returned channel to close.
func (b *fakeBus) holdPosts() chan struct{} {
	hold := make(chan struct{})
	b.mu.Lock()
	b.hold = hold
	b.mu.Unlock()
	return hold
}

// storeUser stores a user message lux did not send.
func (b *fakeBus) storeUser(id string) {
	b.mu.Lock()
	b.stored = append(b.stored, map[string]string{"id": id, "role": "user"})
	b.mu.Unlock()
}

// postedID is the messageID of the nth prompt_async, once it came.
func (b *fakeBus) postedID(t *testing.T, n int) string {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		b.mu.Lock()
		if len(b.posted) > n {
			id, _ := b.posted[n]["messageID"].(string)
			b.mu.Unlock()
			return id
		}
		b.mu.Unlock()
	}
	t.Fatalf("no prompt_async #%d", n+1)
	return ""
}

// assistant is a model step answering the user message parent, as
// opencode 1.18.31 reports it (opencode-acp-legacy-1).
func assistant(parent string) string {
	return `{"id":"evt_0f29ddf72001","type":"message.updated","properties":{"sessionID":"` + ocSession + `","info":{"id":"msg_0f275509d001A2KKdHyv8k2LwM","role":"assistant","parentID":"` + parent + `","sessionID":"` + ocSession + `","time":{"created":1790774169757}}}}`
}

// onBus hands the adapter one bus event and returns once it has handled it.
func onBus(t *testing.T, a *ACP, ev string) {
	t.Helper()
	var e busEvent
	if err := json.Unmarshal([]byte(ev), &e); err != nil {
		t.Fatal(err)
	}
	a.onBus(e)
}

const ocIdle = `{"type":"session.idle","properties":{"sessionID":"` + ocSession + `"}}`

func ocStatus(typ string) string {
	return ocSessionStatus(ocSession, typ)
}

func ocSessionStatus(session, typ string) string {
	return `{"type":"session.status","properties":{"sessionID":"` + session + `","status":{"type":"` + typ + `"}}}`
}

func ocWithBus(t *testing.T) (*ACP, *fakeBus, *agentWire, *inputSink, string) {
	t.Helper()
	return ocWithBusClock(t, nil)
}

// ocWithBusClock is ocWithBus with settle on clk (a wall clock if nil).
func ocWithBusClock(t *testing.T, clk *testClock) (*ACP, *fakeBus, *agentWire, *inputSink, string) {
	t.Helper()
	sink := &inputSink{}
	a, b, w, first := ocWithBusOn(t, clk, sink, sink)
	return a, b, w, sink, first
}

// ocWithBusOn is ocWithBusClock reporting to sink, whose log is log.
func ocWithBusOn(t *testing.T, clk *testClock, sink Sink, log *inputSink) (*ACP, *fakeBus, *agentWire, string) {
	t.Helper()
	b := newFakeBus(t)
	a := NewOpenCode()
	a.bus = newOpencodeBus(b.port(), "/workspace")
	a.settleEvery = 20 * time.Millisecond
	if clk != nil {
		a.clock, a.settleEvery = clk, time.Second
	}
	b.setLoop(true) // the first prompt's loop
	w, first := ocStartedOn(t, a, sink, log)
	// Connected (streamUp has run) and its status read handled.
	waitGen(t, a, 1)
	waitHandled(t, a)
	return a, b, w, first
}

// noConsumed fails if anything was reported read.
func noConsumed(t *testing.T, sink *inputSink, when string) {
	t.Helper()
	if sink.has("consumed") {
		t.Fatalf("%s: %q", when, sink.lines())
	}
}

// With OpenCode's HTTP server: a steer goes through prompt_async under a
// client message id, and is consumed at the first model step answering
// that message, not before; two steers of the same text are told apart by
// their ids.
func TestOpenCodeSteerReceiptFromBus(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	a.Deliver(proto.Input{RequestID: "steer-2", Text: "Before anything else, run `echo STEER`"})
	sink.wait(t, "accepted steer-2 next_step receipt=true")
	w.none() // no second ACP prompt
	b.mu.Lock()
	post := b.posted[0]
	b.mu.Unlock()
	msgID, _ := post["messageID"].(string)
	parts, _ := json.Marshal(post["parts"])
	if !strings.HasPrefix(msgID, "msg_") || len(msgID) != 30 || post["session"] != ocSession || post["directory"] != "/workspace" ||
		string(parts) != `[{"text":"Before anything else, run `+"`echo STEER`"+`","type":"text"}]` {
		t.Fatalf("prompt_async %v", post)
	}
	a.Deliver(proto.Input{RequestID: "steer-3", Text: "Before anything else, run `echo STEER`"})
	sink.wait(t, "accepted steer-3 next_step receipt=true")
	msgID3 := b.postedID(t, 1)
	// The running step (the sleep) still answers the first prompt: neither
	// steer is read.
	onBus(t, a, b.answer("msg_0f274ed8a001VXpumPDla0AnsH"))
	noConsumed(t, sink, "an unrelated step")
	onBus(t, a, b.answer(msgID))
	if l := sink.lines(); l[len(l)-1] != "consumed steer-2" || slices.Contains(l, "consumed steer-3") {
		t.Fatalf("step answering steer-2: %q", l)
	}
	onBus(t, a, b.answer(msgID))
	onBus(t, a, b.answer(msgID3))
	b.setLoop(false)
	w.resolve(first, ocResult)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted steer-2 next_step receipt=true", "accepted steer-3 next_step receipt=true",
		"consumed steer-2", "consumed steer-3", "turn_end", "idle")
}

// Two steers stored during one tool call are both in the context of the
// model step after it, which names only the newer as its parent: both are
// read, and the turn ends once.
func TestOpenCodeOneStepReadsSeveralSteers(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	a.Deliver(proto.Input{RequestID: "s1", Text: "x"})
	a.Deliver(proto.Input{RequestID: "s2", Text: "y"})
	sink.wait(t, "accepted s2")
	b.events <- b.answer(b.postedID(t, 1))
	sink.wait(t, "consumed s2")
	b.setLoop(false)
	w.resolve(first, ocResult)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted s1 next_step receipt=true", "accepted s2 next_step receipt=true",
		"consumed s1", "consumed s2", "turn_end", "idle")
}

// Interrupted with steers unread: OpenCode's cancelled loop never reads
// them, so they are sent again (same request id, new message id) and start
// the next turn, followed on the bus; consumed once, nothing fails. A step
// answering the cancelled copy is not the steer read.
func TestOpenCodeSteerCarriedPastInterrupt(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	a.Deliver(proto.Input{RequestID: "s1", Text: "x"})
	sink.wait(t, "accepted s1")
	firstID := b.postedID(t, 0)
	a.Deliver(proto.Input{RequestID: "int-1", Interrupt: true})
	w.next("session/cancel")
	sink.wait(t, "accepted int-1")
	b.setLoop(false)
	w.resolve(first, ocCancelled)
	again := b.postedID(t, 1)
	if again == firstID {
		t.Fatalf("sent again under the same id %q", again)
	}
	w.none()                       // no empty prompt for the interrupt
	onBus(t, a, b.answer(firstID)) // the cancelled copy: not ours any more
	noConsumed(t, sink, "a step answering the cancelled copy")
	b.events <- b.answer(again)
	sink.wait(t, "consumed s1")
	b.setLoop(false)
	b.events <- ocIdle
	checkCarried(t, w, sink, "s1")
}

// A steer whose prompt_async is still in flight when the interrupted turn
// ends is not lost: the turn waits for it, and once accepted it is sent
// again, as a steer the turn left unread.
func TestOpenCodeReservedSteerCarriedPastInterrupt(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	hold := b.holdPosts()
	a.Deliver(proto.Input{RequestID: "s1", Text: "x"})
	b.postedID(t, 0)
	a.Deliver(proto.Input{RequestID: "int-1", Interrupt: true})
	w.next("session/cancel")
	b.setLoop(false)
	w.resolve(first, ocCancelled)
	waitHeld(t, a)
	b.mu.Lock()
	b.hold = nil
	b.mu.Unlock()
	close(hold)
	again := b.postedID(t, 1)
	b.events <- b.answer(again)
	sink.wait(t, "consumed s1")
	b.setLoop(false)
	b.events <- ocIdle
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false", "accepted int-1 next_turn receipt=false",
		"accepted s1 next_step receipt=true", "turn_end", "consumed s1", "turn_end", "idle")
}

// A step answering a message lux did not send reads no steer, however the
// two generators' ids sort: OpenCode's per-millisecond counter can be ahead
// of lux's in the same millisecond, so its original prompt sorts after a
// steer sent at once.
func TestOpenCodeUntrackedParentReadsNothing(t *testing.T) {
	b := newOpencodeBus(1, "/")
	steer, prompt := "msg_0f29d9777001AAAAAAAAAAAAAA", "msg_0f29d9777002AAAAAAAAAAAAAA"
	b.track(steer, "s1", 0)
	if got := b.answered(prompt); len(got) != 0 {
		t.Fatalf("original prompt parent %s receipts later steer %s: %q", prompt, steer, got)
	}
	if got := b.answered(steer); !slices.Equal(got, []string{"s1"}) {
		t.Fatalf("the steer's own step: %q", got)
	}
}

// A resumed session whose stored messages carry ids ahead of this clock
// (written on a host whose clock ran ahead): a steer still sorts after
// them, and a step answering one of them reads no steer.
func TestOpenCodeSteerSortsAfterStoredMessages(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	ahead := fmt.Sprintf("msg_%012x%s", (time.Now().Add(time.Hour).UnixMilli()*0x1000+7)&(1<<48-1), "BBBBBBBBBBBBBB")
	b.storeUser(ahead)
	a.Deliver(proto.Input{RequestID: "s1", Text: "x"})
	sink.wait(t, "accepted s1")
	steer := b.postedID(t, 0)
	if steer <= ahead {
		t.Fatalf("steer %s sorts before the stored %s", steer, ahead)
	}
	onBus(t, a, b.answer(ahead))
	noConsumed(t, sink, "a step answering the stored message")
	onBus(t, a, b.answer(steer))
	b.setLoop(false)
	w.resolve(first, ocResult)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted s1 next_step receipt=true", "consumed s1", "turn_end", "idle")
}

// Message ids sort after each other, as OpenCode orders messages by id,
// within a millisecond, past its 4,096 counter values, and when the clock
// steps back.
func TestOpenCodeMessageIDsAscend(t *testing.T) {
	b := newOpencodeBus(1, "/")
	now := time.UnixMilli(1790776809335)
	prev := ""
	for i := range 5 {
		id := b.messageID(now.Add(time.Duration(i/2) * time.Millisecond))
		if id <= prev || !strings.HasPrefix(id, "msg_0f29d977") {
			t.Fatalf("%s after %s", id, prev)
		}
		prev = id
	}
	for i := range 5001 {
		at := now.Add(time.Millisecond)
		switch {
		case i == 5000:
			at = now.Add(2 * time.Millisecond)
		case i%1000 == 999:
			at = now.Add(-time.Second)
		}
		id := b.messageID(at)
		if id <= prev {
			t.Fatalf("#%d: %s after %s", i, id, prev)
		}
		prev = id
	}
}

// A steer that reaches OpenCode as its loop ends starts a loop of its own:
// the Run stays busy until the bus says that loop ended, and no turn end is
// reported while it runs; then one for each loop.
func TestOpenCodeLateSteerKeepsRunBusy(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	a.Deliver(proto.Input{RequestID: "late", Text: "x"})
	sink.wait(t, "accepted late")
	msgID := b.postedID(t, 0)
	w.resolve(first, ocResult)
	waitBusTurn(t, a)
	b.events <- b.answer(msgID)
	sink.wait(t, "consumed late")
	noTurnEnd(t, sink, "while the steer's loop runs")
	b.setLoop(false)
	b.events <- ocIdle
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted late next_step receipt=true", "consumed late", "turn_end", "turn_end", "idle")
}

// A loop a client starts over OpenCode's HTTP API (prompt_async, not
// through lux) shows the Run busy until OpenCode reports the session idle;
// retry is busy, and OpenCode's idle pair (session.status idle, then
// session.idle) is one idle.
func TestOpenCodeHTTPTurnShowsBusy(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	b.setLoop(false)
	w.resolve(first, ocResult)
	sink.waitLast(t, "idle")
	b.setLoop(true)
	b.events <- ocStatus("busy")
	sink.waitLast(t, "busy")
	gen := busGen(a)
	b.events <- ocStatus("retry")
	b.events <- ocStatus("busy")
	waitGen(t, a, gen+2) // retry and busy handled
	b.setLoop(false)
	gen = busGen(a)
	b.events <- ocStatus("idle")
	b.events <- ocIdle
	waitGen(t, a, gen+2) // both of the idle pair handled
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false", "turn_end", "idle", "busy", "idle")
	if a.bus.isConnected() {
		t.Fatal("the event stream outlived Run")
	}
}

// lux's ACP turn ends while a loop a client started over HTTP still runs:
// the Run stays busy, with no idle in between, until OpenCode reports the
// session idle; the status read at the turn's end confirms busy.
func TestOpenCodeACPTurnEndsWhileHTTPLoopRuns(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	b.holdStatus(true)
	onBus(t, a, ocStatus("busy"))
	w.resolve(first, ocResult)
	sink.wait(t, "turn_end")
	h := b.nextStatus(t)
	if !h.busy {
		t.Fatal("the status read found no loop")
	}
	close(h.release)
	waitHandled(t, a)
	if l := sink.lines(); l[len(l)-1] != "turn_end" {
		t.Fatalf("after the status read: %q", l)
	}
	b.holdStatus(false)
	b.setLoop(false)
	gen := busGen(a)
	b.events <- ocStatus("idle")
	b.events <- ocIdle
	waitGen(t, a, gen+2)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false", "turn_end", "idle")
}

// The bus said busy and its idle was lost, or raced ahead of the ACP
// result: when lux's turn ends, OpenCode's status is read again, so the
// Run goes idle without waiting for another event.
func TestOpenCodeACPTurnEndRereadsStatus(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	onBus(t, a, ocStatus("busy"))
	b.setLoop(false)
	w.resolve(first, ocResult)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false", "turn_end", "idle")
}

// OpenCode's server goes away during a loop a client started: the Run is
// not left busy on a status nobody can confirm. The stream's end clears
// it; a status read that fails on reconnect reads as not busy; and one
// reconnect asks the server once for each.
func TestOpenCodeServerDownIsNotBusy(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	b.setLoop(false)
	w.resolve(first, ocResult)
	sink.waitLast(t, "idle")
	onBus(t, a, ocStatus("busy"))
	sink.waitLast(t, "busy")
	b.setLoop(true) // OpenCode would say busy, but cannot answer
	b.setStatusFail(true)
	b.holdStatus(true)
	b.mu.Lock()
	gets0, status0 := b.gets, b.statusGets
	b.mu.Unlock()
	b.drop <- struct{}{}
	sink.waitLast(t, "idle")
	h := b.nextStatus(t) // the reconnect's read
	close(h.release)
	waitHandled(t, a)
	b.mu.Lock()
	gets, status := b.gets-gets0, b.statusGets-status0
	b.mu.Unlock()
	if gets != 1 || status != 1 || !a.bus.isConnected() {
		t.Fatalf("one reconnect: %d GET /event, %d GET /session/status, connected %v", gets, status, a.bus.isConnected())
	}
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false", "turn_end", "idle", "busy", "idle")
}

// The Run ends while a client's loop shows it busy and a status read is in
// flight: Run returns without waiting on OpenCode, the event stream and
// the read end with it, and nothing is reported after.
func TestOpenCodeStopEndsStatusFollowing(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	b.holdStatus(true)
	onBus(t, a, ocStatus("busy"))
	w.resolve(first, ocResult)
	sink.wait(t, "turn_end")
	b.nextStatus(t) // held, never released
	_ = a.Stop()
	w.exit()
	if a.bus.isConnected() {
		t.Fatal("the event stream outlived Run")
	}
	if got, want := sink.lines(), []string{"idle", "busy", "accepted prompt next_step receipt=false", "turn_end"}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// The status read on reconnect does not hold up the event stream: while it
// waits for OpenCode, a step answering a steer is read (its receipt) and a
// status event is applied; the read, answering after that event, is
// superseded by it.
func TestOpenCodeReconnectStatusReadDoesNotBlockEvents(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	a.Deliver(proto.Input{RequestID: "s", Text: "x"})
	sink.wait(t, "accepted s")
	msgID := b.postedID(t, 0)
	b.holdStatus(true)
	b.drop <- struct{}{}
	h := b.nextStatus(t) // the reconnect's read, held
	b.events <- b.answer(msgID)
	sink.wait(t, "consumed s")
	gen := busGen(a)
	b.events <- ocStatus("idle")
	waitGen(t, a, gen+1)
	h.pending(t, "events handled") // handled while the read was still held
	close(h.release)               // answers busy: the loop still runs
	waitHandled(t, a)
	b.holdStatus(false)
	b.setLoop(false)
	w.resolve(first, ocResult)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted s next_step receipt=true", "consumed s", "turn_end", "idle")
}

// A status read dispatched while the stream was up answers busy only after
// the stream has dropped, and it cannot reconnect: OpenCode's side stays
// idle while nothing can tell lux it went idle.
func TestOpenCodeStatusReadAcrossDisconnectStaysIdle(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	b.holdStatus(true)
	onBus(t, a, ocStatus("busy"))
	w.resolve(first, ocResult)
	h := b.nextStatus(t) // the turn end's read; the loop runs
	b.setEventFail(true)
	gen := busGen(a)
	b.drop <- struct{}{}
	waitGen(t, a, gen+1) // the disconnect
	sink.waitLast(t, "idle")
	close(h.release)
	waitHandled(t, a)
	if l := sink.lines(); l[len(l)-1] != "idle" || a.bus.isConnected() {
		t.Fatalf("disconnected, after the held read answered busy: %q", l)
	}
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false", "turn_end", "idle")
}

// Two status reads overlap with no bus event between them: the older, which
// saw OpenCode busy, answers last, after the newer saw it idle. The newer
// stands.
func TestOpenCodeOlderStatusReadDoesNotOverwriteNewer(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	b.holdStatus(true)
	onBus(t, a, ocStatus("busy"))
	w.resolve(first, ocResult)
	older := b.nextStatus(t) // the first turn's end; the loop runs
	b.setLoop(false)
	a.Deliver(proto.Input{RequestID: "next", Text: "y"})
	second, _ := w.next("session/prompt")
	sink.wait(t, "accepted next")
	w.resolve(second, ocResult)
	newer := b.nextStatus(t) // the second turn's end; no loop
	if !older.busy || newer.busy {
		t.Fatalf("snapshots: older busy %v, newer busy %v", older.busy, newer.busy)
	}
	close(newer.release)
	sink.waitLast(t, "idle")
	close(older.release)
	waitHandled(t, a)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false", "turn_end",
		"accepted next next_step receipt=false", "turn_end", "idle")
}

// Only the Run's own session counts: status of another client's session or
// of a child session, and a status type lux does not know, change nothing;
// the own session's session.idle alone clears busy.
func TestOpenCodeOtherSessionsDoNotChangeActivity(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	b.setLoop(false)
	w.resolve(first, ocResult)
	sink.waitLast(t, "idle")
	onBus(t, a, ocSessionStatus("ses_other", "busy"))
	onBus(t, a, ocSessionStatus("ses_child", "retry"))
	onBus(t, a, ocStatus("compacting"))
	onBus(t, a, `{"type":"session.idle","properties":{"sessionID":"ses_other"}}`)
	if l := sink.lines(); l[len(l)-1] != "idle" || len(l) != 5 {
		t.Fatalf("after other sessions' status: %q", l)
	}
	onBus(t, a, ocStatus("busy"))
	onBus(t, a, ocSessionStatus("ses_other", "idle"))
	onBus(t, a, ocIdle)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false", "turn_end", "idle", "busy", "idle")
}

// The stream drops while OpenCode runs a client's loop and comes back with
// that loop still running and no new busy event: the read on reconnect
// shows the Run busy again.
func TestOpenCodeReconnectRecoversBusy(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	b.setLoop(false)
	w.resolve(first, ocResult)
	sink.waitLast(t, "idle")
	b.setLoop(true)
	onBus(t, a, ocStatus("busy"))
	b.holdStatus(true)
	b.drop <- struct{}{}
	sink.waitLast(t, "idle")
	h := b.nextStatus(t)
	close(h.release)
	sink.waitLast(t, "busy")
	waitHandled(t, a)
	b.holdStatus(false)
	b.setLoop(false)
	gen := busGen(a)
	b.events <- ocIdle
	waitGen(t, a, gen+1)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false", "turn_end", "idle", "busy", "idle", "busy", "idle")
}

// busGen is the count of bus status events, connects and disconnects the
// adapter has handled.
func busGen(a *ACP) int {
	a.actMu.Lock()
	defer a.actMu.Unlock()
	return a.ocGen
}

// waitGen waits until the adapter has handled bus status events,
// connects and disconnects up to gen.
func waitGen(t *testing.T, a *ACP, gen int) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); busGen(a) < gen; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("bus generation %d, want %d", busGen(a), gen)
		}
	}
}

// nthEndSink holds the adapter's nth acp.turn_end report (from 1) until
// release closes; entered closes when it is reached, finished once it has
// been logged.
type nthEndSink struct {
	*inputSink
	n                          int
	ends                       int
	entered, release, finished chan struct{}
}

func newNthEndSink(n int) *nthEndSink {
	return &nthEndSink{
		inputSink: &inputSink{},
		n:         n,
		entered:   make(chan struct{}),
		release:   make(chan struct{}),
		finished:  make(chan struct{}),
	}
}

func (s *nthEndSink) Event(typ string, v any) {
	if typ == "acp.turn_end" {
		s.mu.Lock()
		s.ends++
		held := s.ends == s.n
		s.mu.Unlock()
		if held {
			close(s.entered)
			<-s.release
			defer close(s.finished)
		}
	}
	s.inputSink.Event(typ, v)
}

func await(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// settled waits until no settle is running: busTurnEnded, which only
// settle calls, has returned.
func settled(a *ACP) {
	a.settleMu.Lock()
	a.settleMu.Unlock() //nolint:staticcheck // the lock itself is the barrier
}

// lateSteerHeldEnd drives a turn whose late steer runs a loop of its own,
// up to busTurnEnded holding that loop's turn end (sink's 2nd), with
// OpenCode's loop over and its bus status oc.
func lateSteerHeldEnd(t *testing.T, oc string) (*ACP, *fakeBus, *agentWire, *nthEndSink) {
	t.Helper()
	sink := newNthEndSink(2)
	a, b, w, first := ocWithBusOn(t, nil, sink, sink.inputSink)
	a.Deliver(proto.Input{RequestID: "late", Text: "x"})
	sink.wait(t, "accepted late")
	msgID := b.postedID(t, 0)
	w.resolve(first, ocResult)
	waitBusTurn(t, a)
	b.events <- b.answer(msgID)
	sink.wait(t, "consumed late")
	b.setLoop(false)
	onBus(t, a, ocStatus(oc))
	await(t, sink.entered, "the late loop's turn end")
	return a, b, w, sink
}

// The late loop's end has cleared lux's turn when a new input starts the
// next one, before that end's idle is published: the Run stays busy (no
// idle while the new prompt runs), and no second busy is reported.
func TestOpenCodeOldTurnEndDoesNotIdleNewTurn(t *testing.T) {
	a, _, w, sink := lateSteerHeldEnd(t, "idle")
	a.Deliver(proto.Input{RequestID: "next", Text: "y"})
	second, _ := w.next("session/prompt")
	sink.wait(t, "accepted next")
	close(sink.release)
	await(t, sink.finished, "the held turn end")
	settled(a)
	if l := sink.lines(); l[len(l)-1] != "turn_end" {
		t.Fatalf("after the old turn's end, with the new prompt running: %q", l)
	}
	w.resolve(second, ocResult)
	checkLines(t, w, sink.inputSink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted late next_step receipt=true", "consumed late", "turn_end",
		"accepted next next_step receipt=false", "turn_end", "turn_end", "idle")
}

// OpenCode's bus reports the session idle after the late loop's end has
// cleared lux's turn and before that end publishes its idle: one idle.
func TestOpenCodeBusIdleBeforeTurnIdleIsOne(t *testing.T) {
	a, _, w, sink := lateSteerHeldEnd(t, "busy")
	onBus(t, a, ocStatus("idle"))
	sink.waitLast(t, "idle")
	close(sink.release)
	await(t, sink.finished, "the held turn end")
	settled(a)
	checkLines(t, w, sink.inputSink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted late next_step receipt=true", "consumed late", "turn_end", "idle", "turn_end")
}

// A resumed session OpenCode already runs a loop for, with the event
// stream up before session/load answers and no busy event after: once the
// session is known its status is read, and the Run shows busy.
func TestOpenCodeResumeReadsStatusOnceSessionKnown(t *testing.T) {
	b := newFakeBus(t)
	b.setLoop(true)
	a := NewOpenCode()
	a.bus = newOpencodeBus(b.port(), "/workspace")
	w, sink := startWire(t, a, proto.ShimConfig{Resume: true, SessionID: ocSession})
	id, _ := w.next("initialize")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}`)
	id, _ = w.next("session/load")
	waitGen(t, a, 1) // streamUp has run, with the session still unknown
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{}}`)
	sink.wait(t, "busy")
	w.exit()
	if got := sink.lines(); !slices.Equal(got, []string{"idle", "busy"}) {
		t.Fatalf("got %q", got)
	}
}

// waitBusTurn waits until the adapter has handled the ACP turn's result.
func waitBusTurn(t *testing.T, a *ACP) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		a.mu.Lock()
		bt := a.busTurn
		a.mu.Unlock()
		if bt {
			return
		}
		if time.Now().After(end) {
			t.Fatal("the ACP result was never handled")
		}
	}
}

// prompt_async answering only after the ACP turn has ended: the steer was
// reserved against that turn, so the Run stays busy for the loop it
// started, whose end is found by asking OpenCode even though no
// session.idle arrives. No turn end is reported while that loop runs.
func TestOpenCodeLateHTTPAcceptance(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	hold := b.holdPosts()
	a.Deliver(proto.Input{RequestID: "late", Text: "x"})
	msgID := b.postedID(t, 0)
	w.resolve(first, ocResult)
	waitHeld(t, a)
	close(hold)
	sink.wait(t, "accepted late")
	b.events <- b.answer(msgID)
	sink.wait(t, "consumed late")
	noTurnEnd(t, sink, "while the steer's loop runs")
	b.setLoop(false) // and its session.idle is lost
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted late next_step receipt=true", "consumed late", "turn_end", "turn_end", "idle")
}

// A steer read by the running loop whose prompt_async answers only after
// the ACP result: that loop is the only one, so the turn ends once, after
// the steer's acceptance.
func TestOpenCodeReservedAlreadyReadEndsOnce(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	hold := b.holdPosts()
	a.Deliver(proto.Input{RequestID: "late", Text: "x"})
	msgID := b.postedID(t, 0)
	onBus(t, a, b.answer(msgID))
	b.setLoop(false)
	w.resolve(first, ocResult)
	waitHeld(t, a)
	close(hold)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted late next_step receipt=true", "consumed late", "turn_end", "idle")
}

// The original loop reads a steer whose prompt_async is still in flight and
// ends; the step answering it reaches lux only after the ACP result, and
// before the acceptance. Seeing it late is not another loop: that steer's
// admission had not completed after the ACP result. One turn end.
func TestOpenCodeHeldOriginalAnswerSeenLateEndsOnce(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	hold := b.holdPosts()
	a.Deliver(proto.Input{RequestID: "late", Text: "x"})
	msg := b.postedID(t, 0)
	b.setLoop(false)
	w.resolve(first, ocResult)
	waitHeld(t, a)
	onBus(t, a, b.answer(msg))
	close(hold)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted late next_step receipt=true", "consumed late", "turn_end", "idle")
}

// The complement of the test above: the original loop ends without reading
// the steer, OpenCode stores it and runs a new loop that answers it and
// ends, all before prompt_async's response reaches lux. lux cannot tell
// this from the original loop's step seen late, so it reports one turn end
// (one transcript turn holding two loops), and only once OpenCode is idle.
func TestOpenCodeLoopAnsweredBeforeHTTPResponseEndsOnceAfterIdle(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	hold := b.holdPosts()
	a.Deliver(proto.Input{RequestID: "late", Text: "x"})
	msg := b.postedID(t, 0)
	b.setLoop(false)
	w.resolve(first, ocResult)
	waitHeld(t, a)
	b.setLoop(true) // the steer's own loop
	onBus(t, a, b.answer(msg))
	noTurnEnd(t, sink, "while the second loop runs")
	b.setLoop(false)
	close(hold)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted late next_step receipt=true", "consumed late", "turn_end", "idle")
}

// noTurnEnd fails if a turn end was reported.
func noTurnEnd(t *testing.T, sink *inputSink, when string) {
	t.Helper()
	if slices.Contains(sink.lines(), "turn_end") {
		t.Fatalf("turn end %s: %q", when, sink.lines())
	}
}

// waitHeld waits until the adapter has handled the ACP result of a turn
// whose steers' prompt_async are still in flight.
func waitHeld(t *testing.T, a *ACP) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		a.mu.Lock()
		held := a.busTurn && a.reserved > 0
		a.mu.Unlock()
		if held {
			return
		}
		if time.Now().After(end) {
			t.Fatal("the ACP result was never handled")
		}
	}
}

// The event stream drops across the step that answers the steer: on
// reconnect, and when the ACP turn ends, lux reads OpenCode's stored
// messages, so the steer is still reported read and the Run goes idle.
func TestOpenCodeReceiptAcrossReconnect(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	a.Deliver(proto.Input{RequestID: "s", Text: "x"})
	sink.wait(t, "accepted s")
	b.drop <- struct{}{}
	b.answer(b.postedID(t, 0)) // stored, never published
	b.setLoop(false)
	w.resolve(first, ocResult)
	checkLines(t, w, sink, "idle", "busy", "accepted prompt next_step receipt=false",
		"accepted s next_step receipt=true", "consumed s", "turn_end", "idle")
}

// prompt_async refusing the steer (it never reached OpenCode): it goes as
// a second ACP prompt instead.
func TestOpenCodeFallsBackToACP(t *testing.T) {
	a, b, w, sink, first := ocWithBus(t)
	b.setStatus(http.StatusBadRequest)
	a.Deliver(proto.Input{RequestID: "s", Text: "x"})
	second, _ := w.next("session/prompt")
	sink.wait(t, "accepted s next_step receipt=false")
	b.setLoop(false)
	w.resolve(first, ocResult)
	w.resolve(second, ocResult)
	sink.waitLast(t, "idle")
}

// A /event request OpenCode takes while starting and never answers
// (1.18.31 does this) is retried, so the stream still connects.
func TestOpenCodeBusRetriesUnansweredStream(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			<-r.Context().Done() // no headers, ever
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"server.connected\",\"properties\":{}}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer srv.Close()
	b := newOpencodeBus(srv.Listener.Addr().(*net.TCPAddr).Port, "/")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.follow(ctx, func(busEvent) {}, nil, nil)
	if !b.waitConnected(context.Background(), 8*time.Second) {
		t.Fatalf("never connected: %v", b.err())
	}
}

// A terminal status refusal before stream registration prevents both the
// initial event request and a reconnect, even if the server would hold it open.
func TestOpenCodeTerminalRefusalBeforeStreamRegistration(t *testing.T) {
	for _, reconnect := range []bool{false, true} {
		name := "first_connection"
		if reconnect {
			name = "reconnect"
		}
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			events, statuses, afterTerminal := 0, 0, 0
			terminal := false
			lateRequest := make(chan struct{}, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				late := terminal
				if late {
					afterTerminal++
				}
				if r.URL.Path == "/event" {
					events++
				} else if r.URL.Path == "/session/status" {
					statuses++
				}
				mu.Unlock()
				if late {
					lateRequest <- struct{}{}
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				switch r.URL.Path {
				case "/session/status":
					http.Error(w, "denied", http.StatusForbidden)
				case "/event":
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK) // clean EOF triggers a reconnect
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()
			b := newOpencodeObserver(srv.Listener.Addr().(*net.TCPAddr).Port, "/", "", "")
			ctx, cancel := context.WithCancel(context.Background())
			entered, release := make(chan struct{}), make(chan struct{})
			registrations := 0
			b.beforeRegister = func() {
				registrations++
				if reconnect && registrations == 1 {
					return
				}
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			b.pause = func(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil }
			sink := newFullSink()
			a := NewOpenCode()
			a.sink = sink
			done := make(chan struct{})
			var result error
			go func() {
				defer close(done)
				result = b.follow(ctx, func(busEvent) {}, nil, nil)
				if result != nil {
					a.observerGaveUp(result)
				}
			}()
			defer func() {
				cancel()
				await(t, done, "follower cleanup")
			}()
			await(t, entered, "stream registration seam")
			var last error
			for range refusalLimit {
				var status any
				_, last = b.get(ctx, "/session/status", &status)
				if !errors.Is(last, errRefused) {
					t.Fatalf("status refusal: %v", last)
				}
				b.refused(last)
			}
			if b.givenUp() != last {
				t.Fatal("observer did not reach terminal refusal")
			}
			mu.Lock()
			terminal = true
			mu.Unlock()
			close(release)
			select {
			case <-lateRequest:
				t.Fatal("HTTP request after terminal refusal; server would hold the stream forever")
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("follower did not return the terminal refusal")
			}
			if result != last {
				t.Fatalf("follower returned %v, want terminal refusal %v", result, last)
			}
			wantWarning := fmt.Sprintf("opencode: its server refused lux %d times in a row; lux no longer follows its activity: %v", refusalLimit, last)
			if got := sink.nextWarning(t); got != wantWarning {
				t.Fatalf("warning %q, want %q", got, wantWarning)
			}
			sink.noMoreWarnings(t)
			mu.Lock()
			defer mu.Unlock()
			wantEvents := 0
			if reconnect {
				wantEvents = 1
			}
			if afterTerminal != 0 || events != wantEvents || statuses != refusalLimit {
				t.Fatalf("requests: after terminal %d, events %d (want %d), statuses %d (want %d)", afterTerminal, events, wantEvents, statuses, refusalLimit)
			}
		})
	}
}

// fakeCLI is an executable that answers --version with version (nothing
// if empty) and otherwise prints the arguments it was started with.
func fakeCLI(t *testing.T, version string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "opencode")
	script := "#!/bin/sh\nfor a; do [ \"$a\" = --version ] && { [ -n \"$V\" ] && echo \"$V\"; exit 0; }; done\necho \"args: $*\"\n"
	if err := os.WriteFile(p, []byte(strings.Replace(script, "$V", version, 2)), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

// startedWith is what the agent is started with when argv runs.
func startedWith(t *testing.T, argv []string) string {
	t.Helper()
	out, err := exec.Command(argv[0], argv[1:]...).Output()
	if err != nil {
		t.Fatalf("%q: %v", argv, err)
	}
	return strings.TrimSpace(string(out))
}

// The command gets a loopback --port only when lux builds it, and then
// only for OpenCode 1.x: 2.x refuses the flags (it runs a private server
// of its own). Which one runs is asked of the CLI itself, as it starts.
func TestOpenCodeCommand(t *testing.T) {
	for _, c := range []struct{ version, want string }{
		{"1.19.6", "args: acp --port P --hostname 127.0.0.1"},
		{"1.19.6-dev", "args: acp --port P --hostname 127.0.0.1"},
		{"", "args: acp --port P --hostname 127.0.0.1"}, // no answer: as before
		{"opencode v2.6.4", "args: acp"},
		{"opencode v2.7.0-beta.1", "args: acp"},
		{"opencode v10.0.0", "args: acp"},
	} {
		a := NewOpenCode()
		argv, _ := a.Command(proto.ShimConfig{Command: []string{fakeCLI(t, c.version), "acp"}, Workdir: "/w"})
		if a.bus == nil || a.bus.dir != "/w" || a.steerBus() == nil {
			t.Fatalf("%s: bus %+v", c.version, a.bus)
		}
		got := strings.Replace(startedWith(t, argv), strconv.Itoa(a.bus.port), "P", 1)
		if got != c.want {
			t.Fatalf("%q: started with %q, want %q", c.version, got, c.want)
		}
	}
	for _, cmd := range [][]string{{"opencode", "acp", "--port", "5000"}, {"my-agent"}, {"wrapper", "--acp", "--readiness-port", "4097"}, {"wrapper", "--port", "x"},
		{"wrapper", "--port", "5000", "--port"}, {"wrapper", "--port=5000", "--port=x"}} {
		b := NewOpenCode()
		argv, _ := b.Command(proto.ShimConfig{Command: cmd})
		observed := b.bus != nil && b.bus.port == 5000 && b.steerBus() == nil
		if strings.Join(argv, " ") != strings.Join(cmd, " ") || (b.bus != nil) != (cmd[0] == "opencode") || (b.bus != nil && !observed) {
			t.Fatalf("%q -> %q, bus %+v", cmd, argv, b.bus)
		}
	}
	if argv, _ := NewACP().Command(proto.ShimConfig{Command: []string{"opencode", "acp"}}); len(argv) != 2 {
		t.Fatalf("generic acp %q", argv)
	}
}

// A command lux builds runs as 1.x was, with its server flags and no
// version switch, when there is no /bin/sh to run the switch, or when the
// shim cannot find the CLI (its start fails, naming it); a CLI found on
// the workload's PATH gets the switch.
func TestOpenCodeCommandWithoutShellOrBinary(t *testing.T) {
	old := binSh
	t.Cleanup(func() { binSh = old })
	flags := func(a *ACP, cli string) []string {
		return []string{cli, "acp", "--port", strconv.Itoa(a.bus.port), "--hostname", "127.0.0.1"}
	}
	cli := fakeCLI(t, "opencode v2.6.4")

	binSh = filepath.Join(t.TempDir(), "no-sh")
	a := NewOpenCode()
	if argv, _ := a.Command(proto.ShimConfig{Command: []string{cli, "acp"}}); !slices.Equal(argv, flags(a, cli)) {
		t.Fatalf("no /bin/sh: %q", argv)
	}
	binSh = old

	for _, name := range []string{"opencode-lux-test-missing", "/nonexistent/opencode"} {
		a := NewOpenCode()
		a.WorkloadEnv([]string{"PATH=" + t.TempDir()})
		if argv, _ := a.Command(proto.ShimConfig{Command: []string{name, "acp"}}); !slices.Equal(argv, flags(a, name)) {
			t.Fatalf("%s missing: %q", name, argv)
		}
	}

	// A name only the workload's PATH has, so the test process's PATH
	// cannot stand in for it.
	onPath := filepath.Join(filepath.Dir(cli), "opencode-lux-test")
	if err := os.Rename(cli, onPath); err != nil {
		t.Fatal(err)
	}
	a = NewOpenCode()
	a.WorkloadEnv([]string{"PATH=/nonexistent:" + filepath.Dir(onPath)})
	if argv, _ := a.Command(proto.ShimConfig{Command: []string{"opencode-lux-test", "acp"}}); argv[0] != "/bin/sh" || startedWith(t, append(argv[:len(argv)-2:len(argv)-2], onPath, "acp")) != "args: acp" {
		t.Fatalf("on the workload's PATH: %q", argv)
	}
}

// A CLI whose --version hangs is started as 1.x (with --port) once the
// probe's bound passes, and one that answers at once without waiting for
// it; either way no process of the probe outlives the agent's start.
func TestOpenCodeCommandVersionProbeBounded(t *testing.T) {
	old := versionProbeSecs
	versionProbeSecs = 2
	t.Cleanup(func() { versionProbeSecs = old })
	hang := filepath.Join(t.TempDir(), "opencode")
	if err := os.WriteFile(hang, []byte("#!/bin/sh\nfor a; do [ \"$a\" = --version ] && exec sleep 300; done\necho \"args: $*\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		bin, want string
		min, max  time.Duration
	}{
		{hang, "args: acp --port P --hostname 127.0.0.1", 1500 * time.Millisecond, 8 * time.Second},
		{fakeCLI(t, "1.18.27"), "args: acp --port P --hostname 127.0.0.1", 0, 1500 * time.Millisecond},
		{fakeCLI(t, "opencode v2.6.4"), "args: acp", 0, 1500 * time.Millisecond},
	} {
		a := NewOpenCode()
		argv, _ := a.Command(proto.ShimConfig{Command: []string{c.bin, "acp"}, Workdir: "/w"})
		cmd := exec.Command(argv[0], argv[1:]...)
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		start := time.Now()
		done := make(chan struct{})
		var out []byte
		var err error
		go func() { out, err = cmd.Output(); close(done) }()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			t.Fatalf("%s: not started", c.bin)
		}
		took := time.Since(start)
		got := strings.Replace(strings.TrimSpace(string(out)), strconv.Itoa(a.bus.port), "P", 1)
		if err != nil || got != c.want || took < c.min || took > c.max {
			t.Fatalf("%s: started with %q (%v) after %v, want %q in [%v, %v]", c.bin, got, err, took, c.want, c.min, c.max)
		}
		// The agent has exited: nothing of its process group may be left
		// (the probe, the watchdog, its sleep).
		left := syscall.Kill(-cmd.Process.Pid, 0) == nil
		for end := time.Now().Add(time.Second); left && time.Now().Before(end); left = syscall.Kill(-cmd.Process.Pid, 0) == nil {
			time.Sleep(20 * time.Millisecond)
		}
		if left {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			t.Fatalf("%s: a process of the probe outlived the start", c.bin)
		}
	}
}

// A server that answers GET /event and closes the stream at once is not
// asked again in a hot loop: every end of the stream is followed by a
// backoff.
func TestOpenCodeBusBacksOffAfterCleanEOF(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	b := newOpencodeBus(srv.Listener.Addr().(*net.TCPAddr).Port, "/")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); b.follow(ctx, func(busEvent) {}, nil, nil) }()
	time.Sleep(200 * time.Millisecond)
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	// 100 ms, then 200 ms, each at least half that: at most 4 requests.
	if calls > 4 {
		t.Fatalf("%d GET /event in 200 ms", calls)
	}
}

// heldSink holds the adapter's report of a turn end until release closes;
// nothing the adapter cancels can end that wait.
type heldSink struct {
	*inputSink
	entered, release, finished chan struct{}
}

func (s *heldSink) Event(typ string, v any) {
	if typ == "acp.turn_end" {
		close(s.entered)
		<-s.release
		defer close(s.finished)
	}
	s.inputSink.Event(typ, v)
}

// Run returns only after the adapter's own goroutines have: a prompt
// waiter still reporting its turn's end when the agent exits holds Run
// until it is done.
func TestOpenCodeRunJoinsItsWorkers(t *testing.T) {
	a := NewOpenCode()
	sink := &heldSink{inputSink: &inputSink{}, entered: make(chan struct{}), release: make(chan struct{}), finished: make(chan struct{})}
	w := startWireSink(t, a, proto.ShimConfig{Prompt: "p"}, sink)
	id, _ := w.next("initialize")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"protocolVersion":1}}`)
	id, _ = w.next("session/new")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"sessionId":"` + ocSession + `"}}`)
	first, _ := w.next("session/prompt")
	w.resolve(first, ocResult)
	<-sink.entered
	w.out.Close()
	// Run's shutdown has begun once its context is cancelled.
	for end := time.Now().Add(5 * time.Second); a.runCtx().Err() == nil; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("Run never began to shut down")
		}
	}
	select {
	case <-w.done:
		t.Fatal("Run returned while the prompt waiter was still reporting the turn end")
	case <-time.After(300 * time.Millisecond):
	}
	close(sink.release)
	<-w.done
	select {
	case <-sink.finished:
	default:
		t.Fatal("Run returned before the prompt waiter finished")
	}
}

// An OpenCode adapter leaves nothing running once its Run has returned:
// its steering worker, bus follower and prompt waiters end with it.
func TestOpenCodeRunLeavesNoGoroutines(t *testing.T) {
	b := newFakeBus(t)
	// stable is the goroutine count once it has stopped falling.
	stable := func() int {
		n, same := runtime.NumGoroutine(), 0
		for same < 5 {
			time.Sleep(20 * time.Millisecond)
			if m := runtime.NumGoroutine(); m < n {
				n, same = m, 0
			} else {
				same++
			}
		}
		return n
	}
	// The fake server's own connections come and go: count from a warm
	// start, then look for growth per lifecycle.
	lifecycle := func() {
		a := NewOpenCode()
		a.bus = newOpencodeBus(b.port(), "/workspace")
		b.setLoop(true)
		w, sink, first := ocStarted(t, a)
		for !a.bus.isConnected() {
			time.Sleep(5 * time.Millisecond)
		}
		a.Deliver(proto.Input{RequestID: "s", Text: "x"})
		sink.wait(t, "accepted s")
		b.setLoop(false)
		w.resolve(first, ocResult)
		sink.wait(t, "turn_end")
		_ = a.Stop()
		w.exit()
		w.out.Close()
	}
	lifecycle()
	b.srv.CloseClientConnections()
	base := stable()
	for range 10 {
		lifecycle()
	}
	b.srv.CloseClientConnections()
	n := stable()
	if n > base {
		buf := make([]byte, 1<<20)
		t.Fatalf("%d goroutines after 10 lifecycles, %d before\n%s", n, base, buf[:runtime.Stack(buf, true)])
	}
}

// OpenCode announces a compaction only on its bus (session.compacted,
// carrying just the session id), never over ACP. lux reports the Run's own
// session's as lux.compacted, once, with the summary and trigger it reads
// from the stored messages, and ignores another session's.
func TestOpenCodeCompactionIsReported(t *testing.T) {
	a, _, w, log, first := ocWithBusOn2(t)
	onBus(t, a, `{"type":"session.compacted","properties":{"sessionID":"ses_other"}}`)
	onBus(t, a, ocCompacted)
	got := waitCompactions(t, log, 1)
	w.resolve(first, ocResult)
	onBus(t, a, ocIdle)
	w.exit()
	got = log.compactions()
	want, _ := json.Marshal(proto.Compaction{SessionID: ocSession, Trigger: "manual", Summary: ocCompactionSummary(t)})
	if !slices.Equal(got, []string{"compacted " + string(want)}) {
		t.Fatalf("got %q", got)
	}
	if log.has("warning") {
		t.Fatalf("warned: %q", log.lines())
	}
}

// ocCompactionMessages are the messages OpenCode 1.18.35 stores for a
// /compact (testdata/opencode-1.18.35-compaction.json, trimmed): a user
// message with a compaction part, then the summary, an assistant message
// with info.summary true answering it.
func ocCompactionMessages(t *testing.T) []any {
	t.Helper()
	b, err := os.ReadFile("testdata/opencode-1.18.35-compaction.json")
	if err != nil {
		t.Fatal(err)
	}
	var msgs []any
	if err := json.Unmarshal(b, &msgs); err != nil {
		t.Fatal(err)
	}
	return msgs
}

// waitCompactions waits until the sink has n compacted lines.
func waitCompactions(t *testing.T, log *inputSink, n int) []string {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if c := log.compactions(); len(c) >= n {
			return c
		}
	}
	t.Fatalf("not %d compactions: %q", n, log.lines())
	return nil
}

// A summary that cannot be read still gives the compaction's record,
// without a summary, and a warning saying why.
func TestOpenCodeCompactionSummaryUnreadable(t *testing.T) {
	a, b, w, log, first := ocWithBusOn2(t)
	b.mu.Lock()
	b.messagesCode = http.StatusInternalServerError
	b.mu.Unlock()
	onBus(t, a, ocCompacted)
	got := waitCompactions(t, log, 1)
	w.resolve(first, ocResult)
	w.exit()
	if want := []string{`compacted {"sessionId":"` + ocSession + `","trigger":""}`}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if next := lineAfter(log.lines(), "compacted "); !strings.HasPrefix(next, "warning opencode: session "+ocSession+" was compacted; its summary could not be read: GET /session/") {
		t.Fatalf("no warning after the record: %q", log.lines())
	}
}

// A summary read that hangs is given up after its timeout: the record
// comes without it.
func TestOpenCodeCompactionSummaryTimesOut(t *testing.T) {
	a, b, w, log, first := ocWithBusOn2(t)
	a.compactionTimeout = 50 * time.Millisecond
	hang := make(chan struct{})
	defer close(hang)
	b.mu.Lock()
	b.messagesHang = hang
	b.mu.Unlock()
	onBus(t, a, ocCompacted)
	got := waitCompactions(t, log, 1)
	w.resolve(first, ocResult)
	w.exit()
	if want := []string{`compacted {"sessionId":"` + ocSession + `","trigger":""}`}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if !log.has("warning opencode: session " + ocSession + " was compacted; its summary could not be read") {
		t.Fatalf("no warning: %q", log.lines())
	}
}

// ocLaterCompaction is ocCompactionMessages as a later compaction would
// store it: ids prefixed by prefix (which must sort above "msg_1267a87")
// and word for PERIWINKLE.
func ocLaterCompaction(t *testing.T, prefix, word string) []any {
	t.Helper()
	b, _ := json.Marshal(ocCompactionMessages(t))
	s := strings.ReplaceAll(strings.ReplaceAll(string(b), "msg_1267a87", prefix), "PERIWINKLE", word)
	var msgs []any
	if err := json.Unmarshal([]byte(s), &msgs); err != nil {
		t.Fatal(err)
	}
	return msgs
}

// ocCompacted is OpenCode's bus event for a compaction of ocSession.
const ocCompacted = `{"type":"session.compacted","properties":{"sessionID":"` + ocSession + `"}}`

// ocUserAfter is a user message stored after both compactions, as an auto
// compaction's synthetic "continue": its summary is an object.
const ocUserAfter = `{"info":{"id":"msg_zzz","role":"user","summary":{"diffs":[]}},"parts":[{"type":"text","text":"continue"}]}`

// Each compaction's record carries its own summary: the oldest summary
// newer than the one last reported, whatever order the page lists them in
// (the second pair is listed first here) and whatever user messages come
// after. A session.compacted whose summary was reported already adds no
// record. A resumed session's summaries from an earlier Run are none of
// this Run's compactions.
func TestOpenCodeEachCompactionTakesItsOwnSummary(t *testing.T) {
	var after any
	_ = json.Unmarshal([]byte(ocUserAfter), &after)
	for _, tc := range []struct {
		name string
		// together: both compactions are stored before the first
		// session.compacted is handled.
		together bool
		// resume: the Run resumes the session (session/load), whose page
		// already holds an earlier Run's PERIWINKLE pair; this Run's
		// compactions are MARIGOLD, then SAFFRON.
		resume bool
	}{{"one after the other", false, false}, {"back to back", true, false}, {"resumed", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			var held []any
			marigold := ocLaterCompaction(t, "msg_1267a9", "MARIGOLD")
			firstPair, secondPair := ocCompactionMessages(t), marigold
			words, stale := [2]string{"PERIWINKLE", "MARIGOLD"}, ""
			var a *ACP
			var b *fakeBus
			var log *inputSink
			var end func()
			if tc.resume {
				held = ocCompactionMessages(t)
				firstPair, secondPair = marigold, ocLaterCompaction(t, "msg_1267b", "SAFFRON")
				words, stale = [2]string{"MARIGOLD", "SAFFRON"}, "PERIWINKLE"
				var w *agentWire
				a, b, w, log = ocResumedWithBus(t, held)
				end = w.exit
			} else {
				var w *agentWire
				var first string
				a, b, w, log, first = ocWithBusOn2(t)
				end = func() { w.resolve(first, ocResult); w.exit() }
			}
			one := append(slices.Clone(held), firstPair...)
			both := append(append(slices.Clone(secondPair), one...), after)
			b.mu.Lock()
			b.whole = one
			if tc.together {
				b.whole = both
			}
			b.mu.Unlock()
			onBus(t, a, ocCompacted)
			waitCompactions(t, log, 1)
			b.mu.Lock()
			b.whole = both
			b.mu.Unlock()
			onBus(t, a, ocCompacted)
			waitCompactions(t, log, 2)
			check := func(got []string) {
				t.Helper()
				if len(got) != 2 || !strings.Contains(got[0], words[0]) || strings.Contains(got[0], words[1]) ||
					!strings.Contains(got[1], words[1]) || strings.Contains(got[1], words[0]) {
					t.Fatalf("got %q", got)
				}
				if stale != "" && slices.ContainsFunc(got, func(l string) bool { return strings.Contains(l, stale) }) {
					t.Fatalf("an earlier Run's summary was reported: %q", got)
				}
			}
			check(log.compactions())
			// The same compaction announced again.
			onBus(t, a, ocCompacted)
			log.wait(t, "warning opencode: session "+ocSession+" was compacted again, with no summary newer than the one already reported")
			end()
			check(log.compactions())
		})
	}
}

// ocResumedWithBus is an OpenCode adapter with its bus that resumes
// ocSession (session/load) whose stored messages are held.
func ocResumedWithBus(t *testing.T, held []any) (*ACP, *fakeBus, *agentWire, *inputSink) {
	t.Helper()
	b := newFakeBus(t)
	b.mu.Lock()
	b.whole = held
	b.mu.Unlock()
	a := NewOpenCode()
	a.bus = newOpencodeBus(b.port(), "/workspace")
	log := &inputSink{}
	w := startWireSink(t, a, proto.ShimConfig{Resume: true, SessionID: ocSession}, warnSink{log})
	id, _ := w.next("initialize")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}`)
	id, _ = w.next("session/load")
	w.send(`{"jsonrpc":"2.0","id":` + id + `,"result":{}}`)
	// setSession reports idle once the load, and the seed before it, are done.
	log.wait(t, "idle")
	return a, b, w, log
}

// warnSink is an inputSink that also logs each lux.warning.
type warnSink struct{ *inputSink }

func (s warnSink) Event(typ string, data any) {
	if typ == proto.EvWarning {
		m, _ := data.(map[string]any)
		s.add(fmt.Sprintf("warning %v", m["message"]))
	}
	s.inputSink.Event(typ, data)
}

// ocWithBusOn2 is ocWithBus whose sink also logs warnings, with the
// compaction's messages stored.
func ocWithBusOn2(t *testing.T) (*ACP, *fakeBus, *agentWire, *inputSink, string) {
	t.Helper()
	log := &inputSink{}
	a, b, w, first := ocWithBusOn(t, nil, warnSink{log}, log)
	b.mu.Lock()
	b.whole = ocCompactionMessages(t)
	b.mu.Unlock()
	return a, b, w, log, first
}

// ocCompactionWith is ocCompactionMessages with edit applied to the user
// message (the compaction part's holder, [0]) and the summary ([1]).
func ocCompactionWith(t *testing.T, edit func(user, summary map[string]any)) []any {
	t.Helper()
	msgs := ocCompactionMessages(t)
	edit(msgs[0].(map[string]any), msgs[1].(map[string]any))
	return msgs
}

// ocCompactionSummary is the summary text OpenCode stored in the testdata.
func ocCompactionSummary(t *testing.T) string {
	t.Helper()
	var text strings.Builder
	for _, p := range ocCompactionMessages(t)[1].(map[string]any)["parts"].([]any) {
		if p := p.(map[string]any); p["type"] == "text" {
			text.WriteString(p["text"].(string))
		}
	}
	return text.String()
}

// The record's trigger is the compaction part's: auto, overflow (with
// auto), or manual.
func TestOpenCodeCompactionTrigger(t *testing.T) {
	for _, tc := range []struct {
		part map[string]any
		want string
	}{
		{map[string]any{"auto": true}, "auto"},
		{map[string]any{"auto": true, "overflow": true}, "overflow"},
		{map[string]any{"auto": false}, "manual"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			a, b, w, log, first := ocWithBusOn2(t)
			b.mu.Lock()
			b.whole = ocCompactionWith(t, func(user, _ map[string]any) {
				part := user["parts"].([]any)[0].(map[string]any)
				delete(part, "auto")
				for k, v := range tc.part {
					part[k] = v
				}
			})
			b.mu.Unlock()
			onBus(t, a, ocCompacted)
			got := waitCompactions(t, log, 1)
			w.resolve(first, ocResult)
			w.exit()
			want, _ := json.Marshal(proto.Compaction{SessionID: ocSession, Trigger: tc.want, Summary: ocCompactionSummary(t)})
			if !slices.Equal(got, []string{"compacted " + string(want)}) {
				t.Fatalf("got %.200q", got)
			}
		})
	}
}

// A summary message with no text: the record without a summary, with the
// trigger, and a warning.
func TestOpenCodeCompactionSummaryWithoutText(t *testing.T) {
	a, b, w, log, first := ocWithBusOn2(t)
	b.mu.Lock()
	b.whole = ocCompactionWith(t, func(_, summary map[string]any) {
		summary["parts"] = slices.DeleteFunc(summary["parts"].([]any), func(p any) bool { return p.(map[string]any)["type"] == "text" })
	})
	b.mu.Unlock()
	onBus(t, a, ocCompacted)
	got := waitCompactions(t, log, 1)
	w.resolve(first, ocResult)
	w.exit()
	if want := []string{`compacted {"sessionId":"` + ocSession + `","trigger":"manual"}`}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if next := lineAfter(log.lines(), "compacted "); next != "warning opencode: session "+ocSession+" was compacted; its summary could not be read: its summary message has no text" {
		t.Fatalf("after the record: %q", next)
	}
}

// The summary is looked for among the session's newest compactionWindow
// messages only: one further back is not read.
func TestOpenCodeCompactionWindow(t *testing.T) {
	a, b, w, log, first := ocWithBusOn2(t)
	b.mu.Lock()
	for i := range compactionWindow {
		var m any
		_ = json.Unmarshal([]byte(fmt.Sprintf(`{"info":{"id":"msg_zzz%03d","role":"assistant"},"parts":[{"type":"text","text":"later"}]}`, i)), &m)
		b.whole = append(b.whole, m)
	}
	b.mu.Unlock()
	onBus(t, a, ocCompacted)
	got := waitCompactions(t, log, 1)
	w.resolve(first, ocResult)
	w.exit()
	if want := []string{`compacted {"sessionId":"` + ocSession + `","trigger":""}`}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if !log.has(fmt.Sprintf("warning opencode: session %s was compacted; its summary could not be read: no summary message among the session's newest %d", ocSession, compactionWindow)) {
		t.Fatalf("no warning: %q", log.lines())
	}
}

// A session.compacted handled once the Run is ending, when no summary read
// can start, is still reported, without a summary, with a warning.
func TestOpenCodeCompactionAfterClose(t *testing.T) {
	a, _, w, log, first := ocWithBusOn2(t)
	w.resolve(first, ocResult)
	w.exit()
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	if !closed {
		t.Fatal("the adapter is not closed after Run")
	}
	onBus(t, a, ocCompacted)
	if got, want := log.compactions(), []string{`compacted {"sessionId":"` + ocSession + `","trigger":""}`}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	if next := lineAfter(log.lines(), "compacted "); next != "warning opencode: session "+ocSession+" was compacted; its summary could not be read: the Run ended before it was read" {
		t.Fatalf("after the record: %q", next)
	}
}
