package proto

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/marcioapm/lux/internal/spec"
)

// Runner ↔ shim.
//
// The shim is PID 1 in every container. It reads ShimConfig from
// /.lux/run/config.json (written by the runner before the container
// starts; no secrets), listens on /.lux/run/shim.sock, and waits for the
// runner to connect and send "start" with the secret values. Nothing secret
// is ever written to the host's disk or to Podman's container config.
//
// Output does not go over the socket: the shim appends records to
// /.lux/run/output-<epoch>.jsonl (after redacting secrets), so a runner
// restart loses nothing. The runner tails that file to relay live output
// and to pick up adapter events (session id, idle/busy, input acks).
//
// When the workload is done the shim writes /.lux/run/exit-<epoch>.json
// and exits with the workload's code.

const (
	ShimDir        = "/.lux"
	ShimRunDir     = "/.lux/run"
	ShimBinary     = "/.lux/bin/lux-shim"
	ShimSocket     = "/.lux/run/shim.sock"
	ShimConfigFile = "/.lux/run/config.json"
	ShimSecretsDir = "/.lux/secrets"
)

func OutputFile(epoch int) string { return "output-" + strconv.Itoa(epoch) + ".jsonl" }
func ExitFile(epoch int) string   { return "exit-" + strconv.Itoa(epoch) + ".json" }

// `lux-shim capabilities` prints a JSON array of the shim features named
// below; a shim that predates the subcommand prints none. The runner
// advertises a feature that needs the shim only on an affirmative answer.
const (
	ShimCapabilitiesCmd = "capabilities"
	// ShimCapReclaim: a ShimStop with KillAtUnixMs SIGTERMs at once, runs no
	// beforeStop, ignores workload grace, and SIGKILLs at that instant.
	ShimCapReclaim = "reclaim-v1"
	// ShimCapOCIDefaults: the shim has ShimOCIDefaultsCmd, so the runner
	// may register it as delegated nested Runs' precreate hook.
	ShimCapOCIDefaults = "oci-defaults-v1"
	// ShimCapRegistry: the shim knows ShimConfig.RegistryProxy and
	// ShimRegistry, and writes EvRegistry.
	ShimCapRegistry = "registry-v1"
)

// ShimOCIDefaultsCmd is `lux-shim oci-defaults MEMORY CPU_QUOTA CPU_PERIOD`,
// a Podman precreate hook. A nested Run's workload gets
// CONTAINERS_CONF_OVERRIDE=ShimOCIConf, whose hooks_dir (ShimOCIHooksDir)
// registers it, so containers it starts default to the Run's limits.
const (
	ShimOCIDefaultsCmd = "oci-defaults"
	ShimOCIDir         = ShimRunDir + "/oci"
	ShimOCIConf        = ShimOCIDir + "/containers.conf"
	ShimOCIHooksDir    = ShimOCIDir + "/hooks.d"
)

type ShimConfig struct {
	RunID   string   `json:"runId"`
	Epoch   int      `json:"epoch"`
	Adapter string   `json:"adapter"`
	Command []string `json:"command"`
	Prompt  string   `json:"prompt,omitempty"`
	// PromptAttachments go with Prompt (spec workload.attachments).
	PromptAttachments []spec.Attachment `json:"promptAttachments,omitempty"`
	// InputsDir is $LUX_INPUTS, where the shim writes each input's images;
	// InputsRoot is the mount it is on, which the shim does not leave
	// writing there.
	InputsDir  string `json:"inputsDir,omitempty"`
	InputsRoot string `json:"inputsRoot,omitempty"`
	Workdir    string `json:"workdir,omitempty"`
	User       string `json:"user,omitempty"` // name or uid[:gid]; empty: root
	// Groups are the workload user's supplementary gids, the primary not
	// among them (docs/podman.md). Empty, or absent from an older runner:
	// the primary group only. Unused for root.
	Groups   []int             `json:"groups,omitempty"`
	TTY      bool              `json:"tty,omitempty"`
	Env      map[string]string `json:"env,omitempty"`
	Init     string            `json:"init,omitempty"`
	GraceSec float64           `json:"graceSec"`
	// BeforeStop, when set, runs in the container on every stop before the
	// workload is signalled (spec.Workload.BeforeStop).
	BeforeStop           []string `json:"beforeStop,omitempty"`
	BeforeStopTimeoutSec float64  `json:"beforeStopTimeoutSec,omitempty"`
	// Resume selects the process resume path (including ResumeCommand).
	// Filesystem restoration need not imply an existing agent session; see AgentResume.
	Resume        bool     `json:"resume,omitempty"`
	ResumeCommand []string `json:"resumeCommand,omitempty"`
	SessionID     string   `json:"sessionId,omitempty"`
	// Paths of mounted volumes: their roots are handed to the workload user
	// when empty (a fresh volume is owned by root).
	VolumePaths []string `json:"volumePaths,omitempty"`
	// MadeParents are directories the runner's engine-store mounts make, as
	// root (in neither the image nor a volume): handed to the workload user.
	MadeParents []string `json:"madeParents,omitempty"`
	// Secrets by name: how each is exposed (values arrive with "start").
	Secrets []spec.Secret `json:"secrets,omitempty"`
	// ArtifactsDir is where the shim stages what `lux-shim publish` sends
	// (root's, closed to the workload) until the runner has taken it.
	ArtifactsDir string `json:"artifactsDir,omitempty"`
	// MCPServers as the spec has them: header values are secret names.
	MCPServers []spec.MCPServer `json:"mcpServers,omitempty"`
	// MCP is MCPServers with header values resolved from the secrets in
	// "start", by the shim, for its adapter. Never serialized: the config
	// file holds no secrets.
	MCP []MCPServer `json:"-"`
	// Services the shim proxies (header values are secret names); their
	// values stay in the shim's memory.
	Services []spec.Service `json:"services,omitempty"`
	// Sync: checkouts to move before init (a resume's sync).
	Sync       *SyncArgs       `json:"sync,omitempty"`
	Checkpoint *CheckpointArgs `json:"checkpoint,omitempty"`
	// DelegateCgroup: the shim splits the Run's cgroup so a container
	// engine in the workload can make cgroups with limits of its own
	// (sandbox.cgroupDelegation; docs/podman.md#limits-of-nested-containers).
	// A shim that cannot falls back to one cgroup and says so once.
	DelegateCgroup bool `json:"delegateCgroup,omitempty"`
	// RegistryProxy: the Run has registry.access, so the shim serves the
	// registry proxy. Its scope, which has a token, comes only in a
	// ShimRegistry message.
	RegistryProxy bool `json:"registryProxy,omitempty"`
}

// AgentResume distinguishes continuing an existing agent session from restoring
// files before the agent ever started (for example, a move during init).
// Keep Resume itself for process/custom ResumeCommand semantics.
func (c ShimConfig) AgentResume() bool { return c.Resume && c.SessionID != "" }

// ShimServicesDir holds each service's socket (a tmpfs of its own).
const ShimServicesDir = "/.lux/services"

// MCPServer is an MCP server as an adapter hands it to its agent.
type MCPServer struct {
	Name    string
	URL     string
	Headers []MCPHeader
}

type MCPHeader struct{ Name, Value string }

// ResolveMCP fills cfg.MCP from the spec's servers and the secret values.
func (cfg *ShimConfig) ResolveMCP(secrets map[string]string) {
	cfg.MCP = nil
	for _, m := range cfg.MCPServers {
		r := MCPServer{Name: m.Name, URL: cfg.MCPURL(m)}
		for _, h := range m.Headers {
			r.Headers = append(r.Headers, MCPHeader{Name: h.Name, Value: secrets[h.Secret]})
		}
		cfg.MCP = append(cfg.MCP, r)
	}
}

// MCPURL is where the agent reaches an MCP server: its url, or for one
// backed by a service, that service's loopback address (which adds the
// headers, so the agent is given none).
func (cfg *ShimConfig) MCPURL(m spec.MCPServer) string {
	if m.Service == "" {
		return m.URL
	}
	for i, v := range cfg.Services {
		if v.Name == m.Service {
			return fmt.Sprintf("http://127.0.0.1:%d%s", spec.ServiceBasePort+i, m.Path)
		}
	}
	return ""
}

// ShimMsg is one line on the shim socket, either direction.
type ShimMsg struct {
	Type string `json:"type"`
	// start
	Secrets map[string]string `json:"secrets,omitempty"`
	Input   *Input            `json:"input,omitempty"` // start (first input), input
	// stop
	Reason string `json:"reason,omitempty"`
	// GraceSec, when set, shortens the stop's grace (the host is going
	// away sooner than the workload's own grace allows).
	GraceSec float64 `json:"graceSec,omitempty"`
	// KillAtUnixMs, for a spot reclamation: SIGTERM now, skipping
	// beforeStop, and SIGKILL to the process group at this instant.
	KillAtUnixMs int64 `json:"killAtUnixMs,omitempty"`
	// A stream's handshake: the connection then carries StreamData lines.
	Stream *StreamOpen `json:"stream,omitempty"`
	// servers: the ones to run now (with a command); any other the shim
	// runs is stopped.
	Servers []ServerSpec `json:"servers,omitempty"`
	// sync
	Sync *SyncArgs `json:"sync,omitempty"`
	// registry
	Registry *RegistryScope `json:"registry,omitempty"`
	// replies
	Error string `json:"error,omitempty"`
	OK    bool   `json:"ok,omitempty"`
}

const (
	ShimStart     = "start"
	ShimInput     = "input"
	ShimInterrupt = "interrupt"
	ShimStop      = "stop"
	ShimPing      = "ping"
	// A connection that starts with stream (exec, attach) carries only that
	// stream from then on, as StreamData lines both ways; the shim's last
	// one has ExitCode or Error.
	ShimStream = "stream"
	// ShimServers reconciles the servers' processes to the set given.
	ShimServers = "servers"
	// ShimSync answers EvSyncFallback: Sync holds the retry's repositories
	// (nil: no retry).
	ShimSync = "sync"
	// ShimRegistry gives the registry proxy its scope: Registry holds it.
	// An error reply means the scope in force, if any, is unchanged.
	ShimRegistry = "registry"
)

// RegistryScope is a Run's registry credential and what it covers, for the
// proxy on spec.RegistryProxyPort. Read and Push are the canonical lists
// luxd recorded. Printing (%v, %+v, %#v, %s) or slogging a RegistryScope or
// a ShimMsg hides Token; their JSON has it. Never log another struct, a
// slice or a raw frame that holds one.
type RegistryScope struct {
	Revision   int       `json:"revision"`
	Host       string    `json:"host"`
	RepoPrefix string    `json:"repoPrefix"`
	Region     string    `json:"region"`
	Read       []string  `json:"read"`
	Push       []string  `json:"push"`
	Token      string    `json:"token"`
	ExpiresAt  time.Time `json:"expiresAt"`
}

const redactedToken = "[REDACTED]"

// redactedScope has none of RegistryScope's methods, so formatting one
// does not recurse.
type redactedScope RegistryScope

func (r RegistryScope) redacted() redactedScope {
	r.Token = redactedToken
	return redactedScope(r)
}

func (r RegistryScope) String() string       { return fmt.Sprintf("%+v", r.redacted()) }
func (r RegistryScope) GoString() string     { return fmt.Sprintf("%#v", r.redacted()) }
func (r RegistryScope) LogValue() slog.Value { return slog.AnyValue(r.redacted()) }

// LogValue hides Registry's token: slog's JSON handler marshals a ShimMsg
// without consulting the LogValuer of a field in it.
func (m ShimMsg) LogValue() slog.Value {
	type plain ShimMsg
	if m.Registry != nil {
		r := RegistryScope(m.Registry.redacted())
		m.Registry = &r
	}
	return slog.AnyValue(plain(m))
}

// Event types the shim writes as ch=event records. The runner forwards the
// lux.* ones to luxd as adapter events; all are visible in the output.
const (
	EvSession  = "lux.session"  // {"sessionId"}
	EvActivity = "lux.activity" // {"activity": "idle" | "busy"}
	// EvInputAck is an input's first answer, exactly one per request id:
	//   {"requestId", "phase":"accepted", "lands":"next_step"|"next_turn", "receipt", "text"?, "truncated"?}
	//   {"requestId", "phase":"failed", "error", "text"?}   (never accepted)
	// A consumer that reads only requestId and error sees what it did before
	// phases existed. The first prompt's id is "prompt".
	EvInputAck = "lux.input"
	// EvInputConsumed: an accepted input with receipt is in the context of
	// the agent's model step. {"requestId"}; at most once per request id.
	EvInputConsumed = "lux.input.consumed"
	// EvInputFailed: an accepted input the agent will never read (the Run
	// stopped first, or the agent dropped it). {"requestId", "error"}; at
	// most once per request id, never after EvInputConsumed.
	EvInputFailed = "lux.input.failed"
	EvInit        = "lux.init" // {"phase": "start" | "done", "exitCode"?}
	EvSync        = "lux.sync" // {"results": [SyncResult]}: the checkouts moved before init
	// EvSyncFallback: before init, these checkouts lack their bundle's base
	// ({"repos": [name]}); the shim waits for a ShimSync with whole-history
	// bundles for them.
	EvSyncFallback = "lux.sync.fallback"
	EvWorkload     = "lux.workload"   // {"phase": "start", "pid"}
	EvStop         = "lux.stop"       // {"reason"}
	EvBeforeStop   = "lux.beforeStop" // {"phase": "start"|"done", "exitCode", "timedOut"}
	EvWarning      = "lux.warning"    // {"message"}
	// EvSessionLost: the agent's session could not be resumed (its state
	// is not in what was restored), so a new one started, told so with
	// the original prompt: {"sessionId", "reason"}. The runner reports it
	// as the Run's session.lost event.
	EvSessionLost = "lux.session.lost"
	// EvCompacted: the agent compacted its conversation, once per
	// compaction: {"sessionId", "trigger": "auto"|"manual"|"overflow"|"",
	// "preTokens"?, "postTokens"?, "summary"?, "summaryTruncated"?}. summary
	// is the text the agent replaced its context with, redacted, at most
	// MaxCompactionSummary bytes. Any lux.warning about it comes after it.
	// Its place relative to the agent's own announcement, per adapter:
	// docs/adapters.md#where-the-record-lands.
	EvCompacted = "lux.compacted"
	// OpenCode subagents: the `task` tool runs one in a child session of
	// the Run's (session.created with parentID), which ACP does not show.
	// lux reads them off OpenCode's bus for every session whose chain of
	// parents reaches the Run's, and writes these records; never streamed
	// text. Details: docs/adapters.md#opencode-subagents.
	//
	// EvOpenCodeSession: a session of the Run's tree other than its own,
	// once per id (OpenCodeSession).
	EvOpenCodeSession = "opencode.session"
	// EvOpenCodeTask: a `task` tool call of a session of the Run's tree
	// and the child session it runs, on each change of status
	// (OpenCodeTask).
	EvOpenCodeTask = "opencode.task"
	// EvOpenCodePart: a child session's tool call, on each change of
	// status (OpenCodePart). input, output and error are redacted and cut.
	EvOpenCodePart = "opencode.part"
	// EvOpenCodeMessage: a child session's assistant message, once, when
	// it completes (OpenCodeMessage).
	EvOpenCodeMessage = "opencode.message"
	// EvOpenCodePermission: OpenCode asked a permission for a session of
	// the Run's tree, and what lux did (OpenCodePermission). A lux.warning
	// follows for one lux answered over HTTP (a child's).
	EvOpenCodePermission = "opencode.permission"
	// EvArtifact: a published file is staged, whole, as file (on the
	// runtime volume): {"id", "name", "description", "contentType",
	// "size", "sha256", "file"}.
	EvArtifact = "lux.artifact"
	// EvServer is a server process's start or exit, a ch=server record
	// naming the server: {"phase": "start"|"exit", "gen", "pid"?,
	// "exitCode"?, "error"?}.
	EvServer = "lux.server"
	// EvRegistry: the registry refused the token of the scope with this
	// revision: {"phase": "refused", "revision"}. At most once per
	// ShimRegistry accepted, so again if a renewed token is refused too.
	EvRegistry = "lux.registry"
)

// MaxCompactionSummary caps lux.compacted's summary, in bytes.
const MaxCompactionSummary = 64 << 10

// Compaction is an agent's compaction of its conversation, as an adapter
// reports it (EvCompacted). Zero fields are ones the agent did not give.
type Compaction struct {
	SessionID  string `json:"sessionId"`
	Trigger    string `json:"trigger"`
	PreTokens  *int64 `json:"preTokens,omitempty"`
	PostTokens *int64 `json:"postTokens,omitempty"`
	Summary    string `json:"summary,omitempty"`
	// SummaryTruncated is set by the shim when it cuts Summary.
	SummaryTruncated bool `json:"summaryTruncated,omitempty"`
}

// Bounds on the text an OpenCode child record carries, in bytes, after
// redaction: a tool call's input (as JSON), its output and error, and a
// message's text.
const (
	MaxOpenCodeInput  = 300
	MaxOpenCodeOutput = 2 << 10
	MaxOpenCodeText   = 2 << 10
)

// OpenCodeSession is EvOpenCodeSession's data. CreatedAt is unix ms.
type OpenCodeSession struct {
	ID        string `json:"id"`
	ParentID  string `json:"parentID"`
	Title     string `json:"title"`
	CreatedAt int64  `json:"createdAt"`
}

// OpenCodeTask is EvOpenCodeTask's data: SessionID's call CallID runs
// ChildSessionID. Status is running, completed or error; Model is the
// task's metadata.model as OpenCode gave it ({modelID, providerID}).
type OpenCodeTask struct {
	SessionID      string          `json:"sessionID"`
	CallID         string          `json:"callID"`
	ChildSessionID string          `json:"childSessionID"`
	Model          json.RawMessage `json:"model,omitempty"`
	Status         string          `json:"status"`
}

// OpenCodeTime is a tool call's start and end, unix ms; 0 is not yet.
type OpenCodeTime struct {
	Start int64 `json:"start,omitempty"`
	End   int64 `json:"end,omitempty"`
}

// OpenCodePart is EvOpenCodePart's data. Status is pending, running,
// completed or error. Input is the call's input as JSON, at most
// MaxOpenCodeInput bytes; Output (completed only) and Error (error only)
// at most MaxOpenCodeOutput. Truncated: one of them was cut.
type OpenCodePart struct {
	SessionID string       `json:"sessionID"`
	MessageID string       `json:"messageID"`
	CallID    string       `json:"callID"`
	Tool      string       `json:"tool"`
	Status    string       `json:"status"`
	Title     string       `json:"title,omitempty"`
	Input     string       `json:"input,omitempty"`
	Output    string       `json:"output,omitempty"`
	Error     string       `json:"error,omitempty"`
	Time      OpenCodeTime `json:"time"`
	Truncated bool         `json:"truncated,omitempty"`
}

// OpenCodeTokens is a message's token usage.
type OpenCodeTokens struct {
	Input      int64 `json:"input"`
	Output     int64 `json:"output"`
	Reasoning  int64 `json:"reasoning"`
	CacheRead  int64 `json:"cacheRead"`
	CacheWrite int64 `json:"cacheWrite"`
}

// OpenCodeMessage is EvOpenCodeMessage's data: Text is the message's text
// parts joined, at most MaxOpenCodeText bytes (Truncated if cut); Cost in
// the provider's currency (USD); Completed unix ms.
type OpenCodeMessage struct {
	SessionID string         `json:"sessionID"`
	MessageID string         `json:"messageID"`
	Role      string         `json:"role"`
	Text      string         `json:"text"`
	Cost      float64        `json:"cost"`
	Tokens    OpenCodeTokens `json:"tokens"`
	Completed int64          `json:"completed"`
	Truncated bool           `json:"truncated,omitempty"`
}

// OpenCodePermission is EvOpenCodePermission's data. Answered is
// PermissionAllowed (lux, or ACP for the Run's own session, allowed it
// once) or PermissionNone (nobody did: Error says why).
type OpenCodePermission struct {
	SessionID    string   `json:"sessionID"`
	PermissionID string   `json:"permissionID"`
	Permission   string   `json:"permission"`
	Patterns     []string `json:"patterns"`
	CallID       string   `json:"callID"`
	Answered     string   `json:"answered"`
	Error        string   `json:"error,omitempty"`
}

const (
	PermissionAllowed = "allow"
	PermissionNone    = "none"
)

// Input phases: lux.input's phase (accepted, failed), and
// AdapterEvent.InputProgress's (consumed, failed).
const (
	InputAccepted = "accepted"
	InputConsumed = "consumed"
	InputFailed   = "failed"
)

// ExitInfo is the shim's account of how the workload ended.
type ExitInfo struct {
	ExitCode int    `json:"exitCode"`
	Signal   string `json:"signal,omitempty"`
	// exited | stopped | init-failed | start-failed
	Reason  string `json:"reason"`
	Message string `json:"message,omitempty"`
	LastSeq int64  `json:"lastSeq"`
	// MemoryOOM is the oom count of memory.events.local in the Run's own
	// cgroup at exit: how often the Run's memory.max was reached with
	// nothing left to reclaim. A limit that fired in a nested container's
	// cgroup is not counted. Absent when the shim could not read it (no
	// such file) or predates the field.
	MemoryOOM *int64 `json:"memoryOOM,omitempty"`
}

// SyncArgs is `lux-shim sync`'s argument: checkouts to move, each to a
// commit in a bundle the runner fetched (git.sync, docs/runspec.md#git).
type SyncArgs struct {
	Repos []SyncRepo `json:"repos"`
}

// Failed is every repository's sync failed with msg.
func (a SyncArgs) Failed(msg string) []SyncResult {
	var out []SyncResult
	for _, r := range a.Repos {
		out = append(out, SyncResult{Repo: r.Name, Ref: r.Ref, Mode: SyncModeOf(r.Mode), To: r.Commit, Status: "failed", Error: msg})
	}
	return out
}

// SyncRepo is one checkout to move. Base, when set, is the bundle's
// prerequisite: the bundle holds only the history after it. Mode is
// SyncRef's.
type SyncRepo struct {
	Name   string `json:"name"`
	Path   string `json:"path"`
	Ref    string `json:"ref"`
	Mode   string `json:"mode,omitempty"`
	Commit string `json:"commit"`
	Branch string `json:"branch,omitempty"`
	Bundle string `json:"bundle"`
	Base   string `json:"base,omitempty"`
}

// SyncResult is one checkout's sync, as its git.sync event reports it.
// Status: up-to-date, fast-forward, reset (tracked files changed or the
// histories diverged: tracked files are the ref's now, untracked and
// ignored ones kept, what was there saved as refs/lux/pre-sync), failed
// (the checkout as it was, or where git stopped in a reset, with
// refs/lux/pre-sync holding what was there). Modes fast-forward and fetch
// never reset; they add kept (not moved: tracked files changed, diverged,
// or HEAD not on the target's branch, or not detached for a tag or sha), ahead (not moved: HEAD has commits on top of the ref's) and
// fetched (mode fetch), with Ahead and Behind: the commits HEAD has that
// the ref's commit has not, and the reverse. MissingBase: failed because
// the checkout lacks the bundle's Base (the runner retries once with the
// whole history); FullBundle: this result is that retry's. Operation, in
// modes fast-forward and fetch: the git operation in progress in the
// checkout (OperationOf) as the result was made, whatever the status.
type SyncResult struct {
	Repo        string `json:"repo"`
	Ref         string `json:"ref"`
	Mode        string `json:"mode,omitempty"`
	From        string `json:"from,omitempty"`
	To          string `json:"to,omitempty"`
	Status      string `json:"status"`
	Dirty       bool   `json:"dirty,omitempty"`
	Diverged    bool   `json:"diverged,omitempty"`
	Ahead       *int   `json:"ahead,omitempty"`
	Behind      *int   `json:"behind,omitempty"`
	Operation   string `json:"operation,omitempty"`
	Saved       string `json:"saved,omitempty"`
	Error       string `json:"error,omitempty"`
	MissingBase bool   `json:"missingBase,omitempty"`
	FullBundle  bool   `json:"fullBundle,omitempty"`
}

// OperationStates is what git leaves in the git dir while a merge,
// rebase, am, cherry-pick, revert or sequence of them waits for the
// workload, in the order OperationOf names them: an am session's
// rebase-apply has applying in it (an apply-backend rebase's has not),
// and a cherry-pick of a range has both CHERRY_PICK_HEAD and
// sequencer/todo, and is a cherry-pick. A sequence is in progress only
// while sequencer/todo exists (what `git cherry-pick --continue` reads;
// without it git reports no cherry-pick or revert in progress): a
// sequencer directory without it is stale and not an operation.
var OperationStates = []string{"MERGE_HEAD", "rebase-merge", "rebase-apply/applying", "rebase-apply", "CHERRY_PICK_HEAD", "REVERT_HEAD", "sequencer/todo"}

// OperationOf names the operation an OperationStates entry stands for:
// merge, rebase, am, cherry-pick, revert or sequencer; "" for anything
// else.
func OperationOf(state string) string {
	switch state {
	case "MERGE_HEAD":
		return "merge"
	case "rebase-merge", "rebase-apply":
		return "rebase"
	case "rebase-apply/applying":
		return "am"
	case "CHERRY_PICK_HEAD":
		return "cherry-pick"
	case "REVERT_HEAD":
		return "revert"
	case "sequencer/todo":
		return "sequencer"
	}
	return ""
}

// Moved: the sync changed the checkout.
func (r SyncResult) Moved() bool {
	return r.Status == "fast-forward" || r.Status == "reset"
}

// MissingBase names the repositories whose sync failed for want of the
// bundle's base.
func MissingBase(results []SyncResult) []string {
	var names []string
	for _, r := range results {
		if r.Status == "failed" && r.MissingBase {
			names = append(names, r.Repo)
		}
	}
	return names
}

// MergeSyncRetry replaces each result retried with a whole-history bundle
// by the retry's, marked FullBundle.
func MergeSyncRetry(results, retried []SyncResult) []SyncResult {
	out := make([]SyncResult, len(results))
	copy(out, results)
	for _, r := range retried {
		r.FullBundle = true
		for i := range out {
			if out[i].Repo == r.Repo {
				out[i] = r
			}
		}
	}
	return out
}
