package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// agyMode makes lux-fake's ACP front end speak as the Antigravity CLI does
// (`agy acp`, 1.6.1; docs/agent-protocols.md), where it differs from the
// plain ACP lux-fake speaks:
//
//   - A session/prompt sent during a turn joins it (read at the next step,
//     as plain lux-fake does), and the turn's newest prompt so far is
//     answered {"stopReason":"end_turn"} at once, with no usage; only the
//     newest is answered when the turn ends, with its stop reason
//     (cancelled after a session/cancel) and usage.
//   - Every model step's message and thought chunks carry its id
//     ("messageId":"step-N"), and a step reading steers begins with a
//     thought chunk under a new id.
//   - The shell tool is agy's run_command: a tool_call in_progress naming
//     the command (rawInput.CommandLine), then a tool_call_update
//     completed, or failed when cancelled, with its output.
//   - Steers a cancelled turn never read stay in its conversation (the
//     transcript), and are not run.
//   - MCP servers also come from plugins' mcp_config.json files (mcp).
type agyMode struct {
	on bool
	mu sync.Mutex
	// n numbers the model steps; last is the id of the running turn's
	// newest prompt (under the agent's mu, through join and startTurnThen).
	n    int
	last json.RawMessage
}

// tag sets a message or thought chunk's step id.
func (g *agyMode) tag(u map[string]any) {
	if !g.on {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	u["messageId"] = fmt.Sprintf("step-%d", g.n)
}

// step begins a model step: a thought chunk under its new id.
func (g *agyMode) step(thought func(text string)) {
	if !g.on {
		return
	}
	g.mu.Lock()
	g.n++
	g.mu.Unlock()
	thought("thinking")
}

// joined makes a prompt joining the running turn its newest and returns
// the id of the one it supersedes, which agy answers at once. Under the
// agent's mu.
func (g *agyMode) joined(id json.RawMessage) json.RawMessage {
	prev := g.last
	g.last = id
	return prev
}

// shell reports a shell command as agy's run_command tool.
func (g *agyMode) shell(rpc func(map[string]any), session string, c shellCall) {
	in := map[string]any{"CommandLine": c.Command, "WaitMsBeforeAsync": 5000}
	u := map[string]any{"sessionUpdate": "tool_call", "toolCallId": c.ID, "name": "run_command", "args": in,
		"status": "in_progress", "kind": "execute", "title": c.Command, "rawInput": in}
	if c.Done {
		out := fmt.Sprintf("Command exited with code %d.\n\nCommand output:\n%s", c.ExitCode, c.Output)
		status := "completed"
		if c.Cancelled {
			status = "failed"
		}
		u["sessionUpdate"], u["status"] = "tool_call_update", status
		u["rawOutput"] = map[string]any{"output": out, "exit_code": c.ExitCode}
		u["content"] = []any{map[string]any{"type": "content", "content": map[string]string{"type": "text", "text": out}}}
	}
	rpc(map[string]any{"method": "session/update", "params": map[string]any{"sessionId": session, "update": u}})
}

// mcp adds to servers the MCP servers of every plugin under
// ~/.gemini/config/plugins/*/mcp_config.json, as agy loads them (streamable
// HTTP: url, or the legacy serverUrl, and headers).
func (g *agyMode) mcp(servers map[string]mcpServer) map[string]mcpServer {
	if !g.on {
		return servers
	}
	files, _ := filepath.Glob(filepath.Join(os.Getenv("HOME"), ".gemini", "config", "plugins", "*", "mcp_config.json"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			fmt.Fprintln(os.Stderr, "mcp config:", err)
			continue
		}
		var cfg struct {
			MCPServers map[string]struct {
				URL       string            `json:"url"`
				ServerURL string            `json:"serverUrl"`
				Headers   map[string]string `json:"headers"`
			} `json:"mcpServers"`
		}
		if err := json.Unmarshal(b, &cfg); err != nil {
			fmt.Fprintln(os.Stderr, "mcp config:", err)
			continue
		}
		for name, s := range cfg.MCPServers {
			if u := cmp.Or(s.URL, s.ServerURL); u != "" {
				servers[name] = mcpServer{URL: u, Headers: s.Headers}
			}
		}
	}
	return servers
}
