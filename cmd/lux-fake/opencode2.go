package main

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"
)

// OpenCode 2's ACP, as far as lux uses it (opencode 2.6.4;
// docs/agent-protocols.md "OpenCode 2.x"), with `lux-fake acp --opencode2`:
//
//   - `--version` prints "opencode v2.6.4-lux-fake" (without --opencode2:
//     "1.0.0-lux-fake", as a 1.x answers with its bare version);
//   - --port and --hostname are refused, as 2.x refuses them: exit 1 with
//     "Unrecognized flag: --port in command opencode acp";
//   - initialize names version 2.6.4-lux-fake and advertises steering
//     (_meta.steering.supported);
//   - _session/steering {sessionId, prompt}: joins the running turn, read
//     at its next step ({outcome: "injected"}), or {outcome:
//     "promptRequired", reason: "noRunningTurn"} when none runs;
//   - a session/prompt while a turn runs fails (-32603 "Session already
//     has an active ACP prompt");
//   - steers a cancelled turn did not read stay queued, and are read with
//     the next session/prompt, before it;
//   - compact: with clientCapabilities.session.compaction, a
//     compaction_update in_progress, then completed with the summary;
//     without it, session_info_update with _meta["opencode/compaction"].

// fakeVersion is what `--version` prints.
func fakeVersion() string {
	if slices.Contains(os.Args, "--opencode2") {
		return "opencode v2.6.4-lux-fake"
	}
	return "1.0.0-lux-fake"
}

// refuseServerFlags exits as OpenCode 2's acp does when given lux's 1.x
// server flags.
func refuseServerFlags() {
	if !slices.Contains(os.Args, "--opencode2") {
		return
	}
	var bad []string
	for _, a := range os.Args[1:] {
		for _, f := range []string{"--port", "--hostname"} {
			if a == f || strings.HasPrefix(a, f+"=") {
				bad = append(bad, f)
			}
		}
	}
	if len(bad) == 0 {
		return
	}
	fmt.Fprintln(os.Stderr, "ERROR")
	for _, f := range bad {
		fmt.Fprintf(os.Stderr, "  Unrecognized flag: %s in command opencode acp\n", f)
	}
	os.Exit(1)
}

// v2Init is what OpenCode 2 adds to initialize's result.
func v2Init(res map[string]any) {
	res["agentInfo"] = map[string]string{"name": "OpenCode", "version": "2.6.4-lux-fake"}
	res["_meta"] = map[string]any{"steering": map[string]bool{"supported": true}}
	caps := res["agentCapabilities"].(map[string]any)
	caps["_meta"] = map[string]bool{"opencode/child-session-updates": true}
}

// v2Compact reports a compaction as OpenCode 2 does (also as session/load
// replays one).
func v2Compact(a *agent, standard func() bool, rpc func(map[string]any)) func(summary string) {
	return func(summary string) {
		up := func(u map[string]any) {
			rpc(map[string]any{"method": "session/update", "params": map[string]any{"sessionId": a.session, "update": u}})
		}
		id := fmt.Sprintf("msg_compaction%d", time.Now().UnixNano())
		if !standard() {
			for _, st := range []string{"started", "completed"} {
				up(map[string]any{"sessionUpdate": "session_info_update", "_meta": map[string]any{
					"opencode/compaction": map[string]string{"status": st, "messageId": id, "reason": "manual"}}})
			}
			return
		}
		up(map[string]any{"sessionUpdate": "compaction_update", "compactionId": id, "status": "in_progress"})
		up(map[string]any{"sessionUpdate": "compaction_summary_chunk", "compactionId": id, "content": map[string]string{"type": "text", "text": summary}})
		up(map[string]any{"sessionUpdate": "compaction_update", "compactionId": id, "status": "completed",
			"summary": []map[string]string{{"type": "text", "text": summary}}})
	}
}

// clientCompaction reports whether initialize's clientCapabilities asked
// for compaction updates.
func clientCompaction(params json.RawMessage) bool {
	var p struct {
		ClientCapabilities struct {
			Session struct {
				Compaction json.RawMessage `json:"compaction"`
			} `json:"session"`
		} `json:"clientCapabilities"`
	}
	_ = json.Unmarshal(params, &p)
	c := strings.TrimSpace(string(p.ClientCapabilities.Session.Compaction))
	return c != "" && c != "null"
}
