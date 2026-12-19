package adapter

import (
	"encoding/json"
	"path/filepath"

	"github.com/marcioapm/lux/internal/proto"
)

// Agy drives the Antigravity CLI (`agy acp`, its ACP stdio server) as the
// ACP adapter does, with what agy does differently (verified against agy
// 1.6.1, docs/agent-protocols.md):
//
//   - Input sent during a turn goes at once as another session/prompt:
//     agy joins it to the running turn and reads it at its next model
//     step. agy answers the turn's earlier prompts end_turn as each newer
//     one comes, and the newest when the turn ends, with the turn's stop
//     reason and usage: the turn ends once, when all are answered, and
//     acp.turn_end carries the newest prompt's result. There is no receipt.
//   - MCP servers go in a file on the secrets tmpfs (CredentialFiles), not
//     in session/new: agy stores session/new's mcpServers, header values
//     included, in its conversation, which is on the state volume.
//
// Its auth is the environment's (AGY_LLM_GATEWAY_*): nothing to write.
type Agy struct{ *ACP }

// NewAgy is the adapter for the Antigravity CLI.
func NewAgy() *Agy {
	a := NewACP()
	a.agy = true
	a.steerKick = make(chan struct{}, 1)
	return &Agy{a}
}

// agyMCPPlugin is the directory of the plugin lux gives agy its MCP servers
// in, under the workload user's home: a plugin of its own, so a user's
// ~/.gemini/config/mcp_config.json is left alone. agy loads
// ~/.gemini/config/plugins/<name>/{plugin.json,mcp_config.json}, also as
// links to read-only files elsewhere, and copies neither anywhere.
const agyMCPPlugin = ".gemini/config/plugins/lux-mcp"

// CredentialFiles: the Run's MCP servers as an agy plugin's mcp_config.json
// (streamable HTTP servers: url and headers), and the plugin's manifest.
// None without MCP servers.
func (g *Agy) CredentialFiles(cfg proto.ShimConfig, _ map[string]string, home string) map[string][]byte {
	if len(cfg.MCP) == 0 {
		return nil
	}
	servers := map[string]any{}
	for _, s := range cfg.MCP {
		headers := map[string]string{}
		for _, h := range s.Headers {
			headers[h.Name] = h.Value
		}
		servers[s.Name] = map[string]any{"url": s.URL, "headers": headers}
	}
	conf, _ := json.Marshal(map[string]any{"mcpServers": servers})
	manifest, _ := json.Marshal(map[string]string{"name": "lux-mcp", "description": "The MCP servers of this lux Run (workload.mcpServers)."})
	dir := filepath.Join(home, agyMCPPlugin)
	return map[string][]byte{
		filepath.Join(dir, "plugin.json"):     manifest,
		filepath.Join(dir, "mcp_config.json"): conf,
	}
}
