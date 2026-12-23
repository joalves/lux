package adapter

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"github.com/marcioapm/lux/internal/proto"
)

// OpenCode 2 (opencode 2.6.4; docs/agent-protocols.md "OpenCode 2.x"):
//
//   - `opencode acp` always runs a private server (`opencode serve --stdio
//     --port 0`, its lease the pipe to acp) that lux cannot reach, and
//     refuses lux's --port/--hostname (versionSwitch keeps them from it);
//     there is no bus.
//   - It takes input during a turn natively: the extension request
//     _session/steering {sessionId, prompt} answers {outcome: "injected"},
//     and the prompt is read at the turn's next step, in the same turn, or
//     {outcome: "promptRequired"} when no turn runs. Nothing says when it
//     is read: no receipt. A second session/prompt during a turn is refused
//     ("Session already has an active ACP prompt").
//   - A steer it took and did not read when its turn is cancelled stays
//     queued in OpenCode, and is read with the next session/prompt.
//   - With clientCapabilities.session.compaction it reports a compaction as
//     compaction_update {compactionId, status, summary}.
//   - With clientCapabilities._meta[ocChildUpdatesMeta] a child session's
//     updates come as opencode/session/child_update notifications (relayed
//     as acp.opencode/session/child_update events), not mixed into the
//     parent's agent_message_chunk stream.

// ocChildUpdatesMeta: the client capability that keeps a child session's
// updates out of the parent's session/update stream (OpenCode 2).
const ocChildUpdatesMeta = "opencode/child-session-updates"

// opencodeMajor is the major version of an agentInfo.version ("2.6.4",
// "v2.6.4"), 0 if it has none.
func opencodeMajor(v string) int {
	v = strings.TrimPrefix(strings.TrimSpace(v), "v")
	major, _, _ := strings.Cut(v, ".")
	n, err := strconv.Atoi(major)
	if err != nil {
		return 0
	}
	return n
}

// isV2: OpenCode 2 or later runs.
func (a *ACP) isV2() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.v2
}

// becomeV2 is initialize saying OpenCode 2 runs: no bus. Runs before the
// bus is followed and before any turn, so nothing reads a.bus meanwhile.
func (a *ACP) becomeV2() {
	a.mu.Lock()
	a.v2, a.bus = true, nil
	a.mu.Unlock()
}

// steerV2 sends input to the running turn as _session/steering: read at
// the turn's next step, without a receipt. If no turn runs (promptRequired),
// or OpenCode refuses it, it starts the next turn instead. One OpenCode
// took as the turn ended may wait unread: the next turn starts at once to
// read it (flush).
func (a *ACP) steerV2(session string, in proto.Input) {
	a.mu.Lock()
	if !a.busy || a.ended || a.stopped {
		a.mu.Unlock()
		a.queueInput(in)
		return
	}
	if len(in.Attachments) > 0 && !a.images {
		a.mu.Unlock()
		a.inputs.fail(a.sink, in, errNoImages)
		return
	}
	n := a.turnN
	a.steering++
	a.mu.Unlock()
	// Whether the turn's result came before OpenCode's answer is decided
	// in the order OpenCode wrote them (readLoop), not by which goroutine
	// handles its own first: a steer answered after the result is for the
	// next turn.
	var after bool
	wait, err := a.rpc.startRead("_session/steering", map[string]any{"sessionId": session, "prompt": inputContent(dialectACP, in)},
		func() { after = a.resultRead.Load() >= n })
	var res json.RawMessage
	if err == nil {
		res, err = wait()
	}
	var r struct {
		Outcome string `json:"outcome"`
	}
	if err == nil {
		err = json.Unmarshal(res, &r)
	}
	if err != nil || r.Outcome != "injected" {
		if err == nil && r.Outcome != "promptRequired" {
			err = errors.New("outcome " + strconv.Quote(r.Outcome))
		}
		if err != nil {
			a.sink.Event(proto.EvWarning, map[string]any{"message": "opencode: _session/steering: " + err.Error() + "; the input starts the next turn"})
		}
		// Queued in the same hold of a.mu that ends the steer: a turn
		// ending meanwhile did not report idle, and this starts the next.
		a.inputs.forget(in.RequestID)
		a.mu.Lock()
		a.steering--
		a.queueLocked(in)
		a.mu.Unlock()
		a.drain()
		a.steerSettled()
		return
	}
	a.mu.Lock()
	a.steering--
	over := !a.busy || a.ended || after
	if over {
		a.flush = true
	} else {
		a.injected++
		a.v2Step.injectedAt = a.v2Step.message
		a.v2Step.toolDone = false
	}
	a.mu.Unlock()
	a.inputs.accept(a.sink, in, Delivery{Lands: LandsNextStep}, "")
	if over {
		a.drain()
	}
	a.steerSettled()
}

// steerSettled reports idle that a turn ending during a steer owed it
// (endTurn), if the steer started no turn after all.
func (a *ACP) steerSettled() {
	a.mu.Lock()
	idle := a.idleOwed && a.steering == 0 && !a.busy && len(a.queue) == 0 && !a.flush
	if idle {
		a.idleOwed = false
	}
	a.mu.Unlock()
	if idle {
		a.activity(true)
	}
}

// v2Steps is what the Run's session updates show of OpenCode 2's steps.
// OpenCode reads steers at a step boundary, so a step that starts after
// the last steer it took (injected) has read them all. A step shows as
// agent text or thought under a messageId other than the one streaming
// when that steer was taken, or as a tool_call after a tool call
// finished since (the next step's; 2.6.4 sends no messageId with tool
// calls, testdata/opencode-2.6.4-*.ndjson).
type v2Steps struct {
	// message: the messageId of the latest agent text or thought;
	// injectedAt: message when the last steer was taken.
	message, injectedAt string
	// toolDone: a tool call finished since the last steer was taken.
	toolDone bool
}

// v2Update notes a session/update of OpenCode 2: steers it took are read
// once a step starts after them (v2Steps); a cancelled turn then has none
// left to read.
func (a *ACP) v2Update(session, kind string, update json.RawMessage) {
	var u struct {
		MessageID string `json:"messageId"`
		Status    string `json:"status"`
	}
	_ = json.Unmarshal(update, &u)
	a.mu.Lock()
	defer a.mu.Unlock()
	if session == "" || session != a.session {
		return
	}
	s := &a.v2Step
	step := false
	switch kind {
	case "agent_message_chunk", "agent_thought_chunk":
		if u.MessageID != "" {
			step = u.MessageID != s.injectedAt
			s.message = u.MessageID
		}
	case "tool_call":
		step = s.toolDone
	case "tool_call_update":
		if u.Status == "completed" || u.Status == "failed" {
			s.toolDone = true
		}
	}
	if step && a.injected > 0 {
		a.injected = 0
	}
}

// v2TurnEnded notes what a turn of OpenCode 2 leaves: a cancelled turn
// with steers no step read since it took them may leave them unread
// (flush).
func (a *ACP) v2TurnEnded(data map[string]any) {
	a.mu.Lock()
	if a.injected > 0 && data["stopReason"] == "cancelled" {
		a.flush = true
	}
	a.injected, a.ended = 0, true
	a.mu.Unlock()
}

// v2Compaction reports a compaction_update of the Run's session that
// completed as lux.compacted, with its summary.
func (a *ACP) v2Compaction(session string, update json.RawMessage) {
	var u struct {
		Status  string `json:"status"`
		Summary []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"summary"`
	}
	if json.Unmarshal(update, &u) != nil || u.Status != "completed" {
		return
	}
	a.mu.Lock()
	// session/load replays the session's earlier compactions, before
	// a.session is set (setSession follows the load): they were reported
	// when they happened, and are not again.
	own := session != "" && session == a.session
	a.mu.Unlock()
	if !own {
		return
	}
	var text strings.Builder
	for _, b := range u.Summary {
		if b.Type == "text" {
			text.WriteString(b.Text)
		}
	}
	var err error
	if text.Len() == 0 {
		err = errors.New("OpenCode sent none")
	}
	reportCompacted(a.sink, "opencode: session", proto.Compaction{SessionID: session, Summary: text.String()}, err)
}
