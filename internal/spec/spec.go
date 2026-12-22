// Package spec is the RunSpec: the immutable description of what a Run
// executes. It is validated and normalized on submission; the normalized form,
// minus secret values, is what luxd stores and what runners receive.
package spec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"path"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

type RunSpec struct {
	Spot      bool              `json:"spot,omitempty" yaml:"spot,omitempty" doc:"Opt into opportunistic Run scheduling, independent of the host's EC2 market. Requires resumePolicy never; omitted resumePolicy normalizes to never. Spot demand never launches hosts. Admission requires spare capacity continuously free for more than 60s and a compatible runner."`
	Name      string            `json:"name,omitempty" yaml:"name,omitempty" doc:"For humans: at most 200 bytes of UTF-8, no control characters. Changeable later (PATCH /v1/runs/{id})."`
	Labels    map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
	Image     Image             `json:"image" yaml:"image"`
	Workload  Workload          `json:"workload" yaml:"workload"`
	Init      *Init             `json:"init,omitempty" yaml:"init,omitempty"`
	Env       map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	Registry  *Registry         `json:"registry,omitempty" yaml:"registry,omitempty" doc:"Registry repository access granted to the Run by its integration (docs/runspec.md#registry-access). Not stored in the spec: GET /v1/runs/{id} shows it as registryAccess."`
	Secrets   []Secret          `json:"secrets,omitempty" yaml:"secrets,omitempty"`
	Git       *Git              `json:"git,omitempty" yaml:"git,omitempty"`
	Volumes   []Volume          `json:"volumes,omitempty" yaml:"volumes,omitempty"`
	Resources Resources         `json:"resources" yaml:"resources" doc:"What the Run gets, and the scheduler reserves on its host. Unset fields take luxd's defaults: cpus 2, memory 8Gi, disk 20Gi, pids 4096, diskGrace 0, unless its operator changed them (LUX_DEFAULT_CPUS, LUX_DEFAULT_MEMORY, LUX_DEFAULT_DISK, LUX_DEFAULT_PIDS, LUX_DEFAULT_DISK_GRACE). disk bounds the writable layer plus state volumes: a Run over it for longer than diskGrace, or at twice it, is stopped and fails."`
	Timeout   Duration          `json:"timeout,omitempty" yaml:"timeout,omitempty" doc:"The most time the Run may spend running, summed over its placements (time stopped, lost, or waiting for a host does not count). Past it, the Run is stopped and fails. Unset: no limit."`
	Placement Placement         `json:"placement" yaml:"placement"`
	Network   Network           `json:"network" yaml:"network"`
	Sandbox   Sandbox           `json:"sandbox" yaml:"sandbox"`
	Artifacts Artifacts         `json:"artifacts" yaml:"artifacts"`
	// Empty means ResumeAuto for normal Runs; spot normalizes it to never.
	ResumePolicy string `json:"resumePolicy,omitempty" yaml:"resumePolicy,omitempty" doc:"What lux does when it moves the Run (a drain, a spot preemption, a migration). auto (the default): resumed elsewhere, restored from its snapshot. restart: started again from scratch elsewhere (empty state volumes, its first command, no session), for workloads safe to rerun whose saved state must not be trusted on another host. manual: ends failed, and an operator's migrate is refused (409 not_movable); a person may resume it. never: it can never be resumed, so every end that would leave it resumable (a move, a requested stop, success, failure) ends it terminated, its outcome in stateReason (e.g. succeeded; resumePolicy never), its state volumes are not snapshotted on exit, and an operator's migrate is refused; a requested resume of one still resting from an older luxd is refused (409 not_resumable); an assignment no runner started may still be placed again. For one-shot work such as a CI job holding a single-use token. transient: a move resumes it elsewhere, as auto, but only from the snapshot its runner exported for that move (a move during its start, from its current snapshot); every other end (a requested stop, an idle stop, success, failure, a lost host, a move after the workload exited or whose export failed or never arrived) ends it terminated as never does (e.g. succeeded; resumePolicy transient), its state volumes not snapshotted on that exit; once terminated, the volumes of every snapshot it took are deleted at the next reaper pass rather than after the tenant's retentionDays (its output and artifacts keep normal retention); a requested resume is refused (409 not_resumable). For read-only one-shot work such as a review. Spot Runs require never."`
}

// RunSpec.ResumePolicy values.
const (
	ResumeAuto    = "auto"
	ResumeRestart = "restart"
	ResumeManual  = "manual"
	ResumeNever   = "never"
	// ResumeTransient moves like auto and ends like never: resumed after a
	// move, terminated on any other end, its snapshots' volumes deleted
	// once it is terminated.
	ResumeTransient = "transient"
)

// moveStops: the stop reasons that move a Run (a drain, a spot preemption,
// a migration) rather than stop it.
var moveStops = []string{"drain", "preempt", "migrate"}

// IsMoveStop reports whether a stop reason moves a Run rather than stops
// it: luxd places a moved Run again as soon as it has stopped (resumed, or
// restarted from scratch) unless its resumePolicy ends it (FailsOnMove),
// and the runner's export decision (ExportsOnStop) reads it too.
func IsMoveStop(stop string) bool { return slices.Contains(moveStops, stop) }

// FailsOnMove reports whether a resumePolicy ends the Run, rather than
// placing it again, when lux moves it: manual (failed) and never
// (terminated).
func FailsOnMove(policy string) bool { return policy == ResumeManual || policy == ResumeNever }

// RefusesResume reports whether a resumePolicy refuses every requested
// resume: never and transient. Whether a stop exports the Run's state
// volumes is ExportsOnStop.
func RefusesResume(policy string) bool { return policy == ResumeNever || policy == ResumeTransient }

// ExportsOnStop reports whether a placement stopped for stop exports its
// state volumes under a resumePolicy: never does not, transient only for a
// move (IsMoveStop), every other policy does. A terminate or cancel exports
// nothing under any policy; that is the runner's own check.
func ExportsOnStop(policy, stop string) bool {
	switch policy {
	case ResumeNever:
		return false
	case ResumeTransient:
		return IsMoveStop(stop)
	}
	return true
}

// Image is exactly one of a pinned reference or a build.
type Image struct {
	Ref          string         `json:"ref,omitempty" yaml:"ref,omitempty"`
	Build        *Build         `json:"build,omitempty" yaml:"build,omitempty"`
	RegistryAuth []RegistryAuth `json:"registryAuth,omitempty" yaml:"registryAuth,omitempty" doc:"Credentials for private registries, used by the runner for every pull and push of the placement (image.ref, FROM bases, the build cache). Never in the container."`
}

// RegistryAuth logs the runner in to a registry. The secret stays the
// runner's: it never enters the container.
type RegistryAuth struct {
	Registry string `json:"registry" yaml:"registry" doc:"The registry's host, with an optional port: ghcr.io, 123.dkr.ecr.eu-west-1.amazonaws.com, 10.0.0.5:5000. No scheme or path."`
	Secret   string `json:"secret" yaml:"secret" doc:"The secret (in secrets) holding user:password, or a bare token (sent as the password, with the user lux)."`
}

type Build struct {
	Containerfile string `json:"containerfile" yaml:"containerfile"`
	// Context is an optional artifact id whose contents are the build context.
	Context string            `json:"context,omitempty" yaml:"context,omitempty"`
	Args    map[string]string `json:"args,omitempty" yaml:"args,omitempty"`
	Cache   string            `json:"cache,omitempty" yaml:"cache,omitempty" doc:"A registry repository (no tag), e.g. registry.example.com/team/lux-cache, shared by hosts: a host pulls <cache>:<build key> instead of building, and pushes what it builds there. The key covers the tenant, egress rules, pinned Containerfile and args."`
}

type Workload struct {
	// generic | acp | claude-code | codex | opencode | agy
	Adapter string   `json:"adapter" yaml:"adapter"`
	Command []string `json:"command,omitempty" yaml:"command,omitempty"`
	Prompt  string   `json:"prompt,omitempty" yaml:"prompt,omitempty"`
	// Attachments go with the first prompt (request id "prompt"), and only
	// on the Run's first placement.
	Attachments []Attachment `json:"attachments,omitempty" yaml:"attachments,omitempty" doc:"Images given to the agent with its first prompt (request id prompt), each also written to $LUX_INPUTS/prompt/. At most 10, each at most 5 MiB decoded. Agent adapters only: a generic workload is refused (400 attachments_unsupported); a bad one is refused with 400 invalid_attachment."`
	Workdir     string       `json:"workdir,omitempty" yaml:"workdir,omitempty"`
	// User the workload runs as; defaults to the image's user.
	User        string   `json:"user,omitempty" yaml:"user,omitempty" doc:"Who the workload runs as: a name or uid, optionally with :gid (numeric); default: the image's USER. Its supplementary groups: docs/podman.md."`
	TTY         bool     `json:"tty,omitempty" yaml:"tty,omitempty"`
	Resume      *Resume  `json:"resume,omitempty" yaml:"resume,omitempty"`
	IdleTimeout Duration `json:"idleTimeout,omitempty" yaml:"idleTimeout,omitempty" doc:"Stop and snapshot an idle agent after this duration with no pending input. Agent adapters only. Zero or unset: never; otherwise 1m to 24h. Each placement starts a fresh clock. The stop reason is idle, not a failure."`
	// Grace is how long a graceful stop waits before SIGKILL.
	Grace      Duration    `json:"grace,omitempty" yaml:"grace,omitempty"`
	BeforeStop *BeforeStop `json:"beforeStop,omitempty" yaml:"beforeStop,omitempty" doc:"A command run in the container on every stop, before the workload is signalled: a stop asked for, a terminate, a timeout, a drain. Its output is the Run's; it can publish files as artifacts (/.lux/bin/lux-shim publish FILE). It cannot run when the container dies or its host is lost."`
	MCPServers []MCPServer `json:"mcpServers,omitempty" yaml:"mcpServers,omitempty" doc:"MCP servers (streamable HTTP) the agent connects to, through its adapter. Each URL's host must be allowed by network.egress (unless unrestricted), and may not be the control plane's."`
	Services   []Service   `json:"services,omitempty" yaml:"services,omitempty" doc:"HTTP services the workload calls through a local socket (/.lux/services/<name>.sock, named in LUX_SERVICE_<NAME>), which adds their headers: the workload never holds the credentials. Same URL rules as mcpServers."`
	Servers    []Server    `json:"servers,omitempty" yaml:"servers,omitempty" doc:"Servers: named ports of the Run, each optionally with a command lux starts in the container, as the workload's user with its environment. Started on every start of the Run (a resume, a migration), like every server attached to it; deleted when it is terminated. More can be added while it runs (POST /v1/runs/{id}/servers) or attached (POST /v1/servers/{id}/attach)."`
}

// Server is a named port of a Run, with an optional command that serves
// it. Its output is the Run's, as records with ch "server".
type Server struct {
	Name      string            `json:"name" yaml:"name" doc:"Unique: 1-30 lowercase letters, digits and -, starting with a letter, not ending in -. Its preview URL is <name>-<8 characters of its id>.<preview domain>."`
	Port      int               `json:"port" yaml:"port" doc:"The TCP port it listens on in the container, 1-65535 (not a service's loopback port)."`
	Command   []string          `json:"command,omitempty" yaml:"command,omitempty" doc:"argv, run with the workload's PATH, user and environment. None: only the port is exposed (something else starts the server)."`
	Workdir   string            `json:"workdir,omitempty" yaml:"workdir,omitempty" doc:"Where the command runs; a relative path is against the workload's workdir (default: the workload's workdir)."`
	Env       map[string]string `json:"env,omitempty" yaml:"env,omitempty" doc:"More environment for the command (not secret: it is stored with the Run)."`
	AfterSync []string          `json:"afterSync,omitempty" yaml:"afterSync,omitempty" doc:"argv run before the command whenever it starts after a repository sync (a resume with sync, POST /v1/runs/{id}/sync), e.g. an install. Without it a sync of a running Run leaves the server running (hot reload)."`
	Inject    string            `json:"inject,omitempty" yaml:"inject,omitempty" doc:"HTML added right after the <head> tag of the HTML pages a browser navigates to: a <script>, <link> or <meta>. Not secret: it is stored with the Run and visible to anyone who can read the page. At most 8 KiB."`
}

// MaxServerInject bounds a server's inject, in bytes.
const MaxServerInject = 8 << 10

// MaxRunName bounds a Run's name, in bytes.
const MaxRunName = 200

// CheckRunName is what a Run's name must be, at submit and on rename: at
// most MaxRunName bytes of UTF-8 without control characters (C0, DEL,
// C1). "" is no name.
func CheckRunName(name string) error {
	if len(name) > MaxRunName {
		return fmt.Errorf("name: %d bytes, at most %d", len(name), MaxRunName)
	}
	if !utf8.ValidString(name) {
		return errors.New("name: not valid UTF-8")
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return fmt.Errorf("name: control character %U", r)
		}
	}
	return nil
}

// serverNameRe: a DNS label's worth of a preview host name, which also
// carries the Run's suffix: 1-30 characters, a letter first, no - last.
var serverNameRe = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,28}[a-z0-9])?$`)

// ValidServerName reports whether name is a valid server name.
func ValidServerName(name string) bool { return serverNameRe.MatchString(name) }

// ValidateServer lists what is wrong with a server (at names it in the
// messages), given the spec it belongs to: its name, port, command,
// workdir and environment. Uniqueness is the caller's.
func (s *RunSpec) ValidateServer(at string, sv Server) []string {
	var errs []string
	if !ValidServerName(sv.Name) {
		errs = append(errs, fmt.Sprintf("%s: invalid name %q (1-30 of a-z, 0-9 and -, starting with a letter, not ending in -)", at, sv.Name))
	}
	if slices.ContainsFunc(s.Network.Ports, func(p Port) bool { return p.Name == sv.Name }) {
		errs = append(errs, fmt.Sprintf("%s: %q is a network.ports name: a port-forward by name would be ambiguous", at, sv.Name))
	}
	if sv.Port < 1 || sv.Port > 65535 {
		errs = append(errs, fmt.Sprintf("%s.port: need 1-65535", at))
	} else if j := sv.Port - ServiceBasePort; j >= 0 && j < len(s.Workload.Services) && s.Workload.Services[j].Loopback {
		errs = append(errs, fmt.Sprintf("%s.port: %d is service %q's loopback port", at, sv.Port, s.Workload.Services[j].Name))
	} else if s.registryProxyPort(sv.Port) {
		errs = append(errs, fmt.Sprintf("%s.port: %d is the registry proxy's port (registry.access)", at, sv.Port))
	}
	if sv.Command != nil && (len(sv.Command) == 0 || sv.Command[0] == "") {
		errs = append(errs, fmt.Sprintf("%s.command: an empty command (leave it out for a port only)", at))
	}
	if sv.AfterSync != nil && (len(sv.AfterSync) == 0 || sv.AfterSync[0] == "") {
		errs = append(errs, fmt.Sprintf("%s.afterSync: an empty command (leave it out for none)", at))
	}
	if len(sv.AfterSync) > 0 && len(sv.Command) == 0 {
		errs = append(errs, fmt.Sprintf("%s.afterSync: needs a command to run before", at))
	}
	if strings.ContainsRune(sv.Workdir, 0) || slices.Contains(strings.Split(sv.Workdir, "/"), "..") {
		errs = append(errs, fmt.Sprintf("%s.workdir: no .. and no NUL", at))
	}
	switch {
	case len(sv.Inject) > MaxServerInject:
		errs = append(errs, fmt.Sprintf("%s.inject: %d bytes, at most %d", at, len(sv.Inject), MaxServerInject))
	case !utf8.ValidString(sv.Inject):
		errs = append(errs, fmt.Sprintf("%s.inject: not valid UTF-8", at))
	case strings.ContainsRune(sv.Inject, 0):
		errs = append(errs, fmt.Sprintf("%s.inject: contains NUL", at))
	}
	for k := range sv.Env {
		if !envRe.MatchString(k) {
			errs = append(errs, fmt.Sprintf("%s.env: invalid name %q", at, k))
		} else if strings.HasPrefix(k, "LUX_") {
			errs = append(errs, fmt.Sprintf("%s.env: %q: the LUX_ prefix is reserved", at, k))
		}
	}
	return errs
}

// ServerWorkdir is where a server's command runs: its workdir, against
// the workload's when relative; "" leaves it to the workload's.
func ServerWorkdir(workload, dir string) string {
	switch {
	case dir == "":
		return workload
	case path.IsAbs(dir):
		return path.Clean(dir)
	case workload == "":
		return dir // against the user's home, where the workload runs then
	}
	return path.Join(workload, dir)
}

// BeforeStop is what the workload leaves behind as it stops: a command run
// once, as the workload's user with its environment and working directory,
// before the workload is told to stop. It is bounded by Timeout and never
// outlasts the stop's grace, so a stop is never held up by it.
type BeforeStop struct {
	Command []string `json:"command" yaml:"command" doc:"argv; run with the workload's PATH"`
	Timeout Duration `json:"timeout,omitempty" yaml:"timeout,omitempty" doc:"default 10s; at most the workload's grace"`
}

// DefaultBeforeStopTimeout bounds a beforeStop command left without one.
const DefaultBeforeStopTimeout = 10 * time.Second

// Service is an HTTP service proxied into the container. Header values come
// only from secrets and stay in lux-shim's memory: the workload never has
// them.
type Service struct {
	Name    string      `json:"name" yaml:"name" doc:"Unique name: the socket is /.lux/services/<name>.sock. Lowercase letters, digits, - and _."`
	URL     string      `json:"url" yaml:"url" doc:"Where requests go: http or https, without credentials. A request's path is appended to this URL's."`
	Headers []MCPHeader `json:"headers,omitempty" yaml:"headers,omitempty" doc:"Headers set on every request (replacing the workload's own of the same name), each valued from a secret."`
	// Loopback also serves it on 127.0.0.1 in the Run (for clients that
	// take a URL, not a socket: an agent's MCP client).
	Loopback bool `json:"loopback,omitempty" yaml:"loopback,omitempty" doc:"Also serve it on http://127.0.0.1:<port> inside the Run (LUX_SERVICE_<NAME>_URL), for clients that need a URL; an mcpServers entry can then name it."`
}

// ServiceBasePort: a loopback service's port is this plus its index in
// workload.services, the same on every placement.
const ServiceBasePort = 41000

// RegistryProxyPort is the registry proxy's loopback port, the same in
// every Run with registry.access, so image refs are stable.
const RegistryProxyPort = 40999

// registryProxyPort reports whether port is taken by the registry proxy:
// only in a Run with registry.access, empty lists included.
func (s *RunSpec) registryProxyPort(port int) bool {
	return port == RegistryProxyPort && s.Registry != nil && s.Registry.Access != nil
}

// ServicePort is the loopback port of the named service, or 0.
func (s *RunSpec) ServicePort(name string) int {
	for i, v := range s.Workload.Services {
		if v.Name == name && v.Loopback {
			return ServiceBasePort + i
		}
	}
	return 0
}

// MCPServer is a remote MCP server the agent is given. Header values come
// only from secrets, so none is ever stored in the spec.
type MCPServer struct {
	Name    string      `json:"name" yaml:"name" doc:"Unique name; the agent sees its tools under it. Lowercase letters, digits, - and _."`
	URL     string      `json:"url,omitempty" yaml:"url,omitempty" doc:"The server's streamable HTTP endpoint: http or https, without credentials. Or service instead."`
	Headers []MCPHeader `json:"headers,omitempty" yaml:"headers,omitempty" doc:"Headers sent on every request, each valued from a secret (the agent then holds them; prefer service)."`
	Service string      `json:"service,omitempty" yaml:"service,omitempty" doc:"A workload.services entry with loopback: the agent is given its loopback address, and the service adds the headers, so the agent never holds them. Instead of url and headers."`
	Path    string      `json:"path,omitempty" yaml:"path,omitempty" doc:"With service: the MCP endpoint's path, appended to the service's URL (default: none, the URL itself)."`
}

type MCPHeader struct {
	Name   string `json:"name" yaml:"name" doc:"The HTTP header's name, e.g. Authorization."`
	Secret string `json:"secret" yaml:"secret" doc:"The secret (in secrets) whose value is the header's whole value, e.g. \"Bearer …\"."`
}

type Resume struct {
	Command []string `json:"command,omitempty" yaml:"command,omitempty"`
}

type Init struct {
	Script string `json:"script" yaml:"script"`
}

type Secret struct {
	Name  string `json:"name" yaml:"name"`
	Value string `json:"value,omitempty" yaml:"value,omitempty"`
	As    string `json:"as,omitempty" yaml:"as,omitempty"` // env | file | none
	Path  string `json:"path,omitempty" yaml:"path,omitempty"`
	// Git marks a secret used only by the runner (a git credential): it is
	// never placed in the container.
	RunnerOnly bool `json:"runnerOnly,omitempty" yaml:"-"`
}

type Git struct {
	Repositories []Repository `json:"repositories" yaml:"repositories"`
	Push         *Push        `json:"push,omitempty" yaml:"push,omitempty"`
	// DroppedCredentials: credentials removed from secrets with the failed
	// clone of the only repository using them.
	DroppedCredentials []string `json:"droppedCredentials,omitempty" yaml:"-" doc:"Set by luxd: credentials removed from secrets with a failed clone's repository, the only one using them. A resume's value under one of these names is not declared as a secret the workload sees."`
}

type RepositoryFrom struct {
	Run        string `json:"run" yaml:"run"`
	Repo       string `json:"repo" yaml:"repo"`
	Checkpoint string `json:"checkpoint,omitempty" yaml:"-"`
	Head       string `json:"head,omitempty" yaml:"-"`
	Branch     string `json:"branch,omitempty" yaml:"-"`
}

type Repository struct {
	From       *RepositoryFrom `json:"from,omitempty" yaml:"from,omitempty"`
	Name       string          `json:"name" yaml:"name"`
	URL        string          `json:"url" yaml:"url"`
	Ref        string          `json:"ref,omitempty" yaml:"ref,omitempty"`
	Credential string          `json:"credential,omitempty" yaml:"credential,omitempty"`
	// Path inside the container; defaults to <workspace volume>/repos/<name>.
	Path string `json:"path,omitempty" yaml:"path,omitempty"`
	// Push: false keeps a repository out of pushes (one cloned for context;
	// its credential may be read-only). Default true.
	Push *bool `json:"push,omitempty" yaml:"push,omitempty"`
	// AddedBy: added to a Run on resume, not submitted with it. A clone
	// that fails drops it rather than failing the placement.
	AddedBy string `json:"addedBy,omitempty" yaml:"-" doc:"Set by luxd: the resume request that added it."`
}

// Pushed reports whether pushes include the repository.
func (r Repository) Pushed() bool { return r.Push == nil || *r.Push }

type Push struct {
	Branch string `json:"branch" yaml:"branch"`
}

type Volume struct {
	Name string `json:"name" yaml:"name"`
	Path string `json:"path" yaml:"path"`
	Kind string `json:"kind" yaml:"kind"` // state | ephemeral | cache
}

type Resources struct {
	CPUs   float64 `json:"cpus,omitempty" yaml:"cpus,omitempty"`
	Memory Bytes   `json:"memory,omitempty" yaml:"memory,omitempty"`
	Disk   Bytes   `json:"disk,omitempty" yaml:"disk,omitempty"`
	Pids   int64   `json:"pids,omitempty" yaml:"pids,omitempty"`
	// Size is resolved at submit and never stored in the spec.
	Size string `json:"size,omitempty" yaml:"size,omitempty" doc:"A size of a shaped pool's ladder (e.g. m-2-arm64; GET /v1/pools lists each pool's sizes): the Run gets that size's cpus, memory and disk. Not with cpus, memory or disk (422 size_conflict); a name the pool lacks is 422 unknown_size; on an unshaped pool, 422 size_unsupported. On a shaped pool, cpus, memory and disk without size are rounded up to the smallest size covering every one given, and none of them takes the pool's default size; luxd's resource defaults apply only on unshaped pools. Never stored in the spec: the Run's sizing says what was asked and what it got."`
	// Unset takes luxd's default; Normalize stores it set, so an explicit 0
	// survives a later change of that default.
	DiskGrace OptionalDuration `json:"diskGrace,omitzero" yaml:"diskGrace,omitempty" doc:"How long the Run may stay over disk before it is stopped, 0 to 1h (e.g. 5m). The runner stops it once disk use has been over the limit on every sample for this long; a sample at or under the limit restarts the count. At twice the disk it is stopped at once, whatever the grace. 0: stopped on the first sample over. Unset: luxd's default (LUX_DEFAULT_DISK_GRACE, 0 unless changed), stored in the Run's spec at submit."`
}

// MaxDiskGrace bounds resources.diskGrace: a grace much longer than this is
// no longer a brief overshoot, and the host's disk is shared.
const MaxDiskGrace = time.Hour

// Problems is what Normalize refuses in resources once defaults are filled;
// a resume that changes them is held to the same rules.
func (r Resources) Problems() []string {
	var out []string
	if r.CPUs < 0 || r.Memory < 0 || r.Disk < 0 || r.Pids < 0 {
		out = append(out, "resources must not be negative")
	}
	out = append(out, DiskGraceProblems("resources.diskGrace", r.DiskGrace.Duration.Duration)...)
	return out
}

// DiskGraceProblems refuses a disk grace outside [0, MaxDiskGrace]; name
// is how the caller's input calls it.
func DiskGraceProblems(name string, d time.Duration) []string {
	switch {
	case d < 0:
		return []string{name + " must not be negative"}
	case d > MaxDiskGrace:
		return []string{fmt.Sprintf("%s must be at most %s, got %s", name, MaxDiskGrace, d)}
	}
	return nil
}

type Placement struct {
	Pool     string            `json:"pool,omitempty" yaml:"pool,omitempty" doc:"The pool to run in. Empty: the tenant's default pool, else the platform's, else the pool named default; resolved at submit and stored."`
	PoolID   string            `json:"poolId,omitempty" yaml:"poolId,omitempty" doc:"The pool to run in, by its id (pool_…), which a rename keeps: the tenant's pool with that id, else the platform's. An id no such pool has is refused at submit (422 unknown_pool). Not with pool; at submit, pool is set to that pool's name."`
	Requires map[string]string `json:"requires,omitempty" yaml:"requires,omitempty"`
	Prefers  map[string]string `json:"prefers,omitempty" yaml:"prefers,omitempty"`
	// Preemptible: nil is true.
	Preemptible *bool `json:"preemptible,omitempty" yaml:"preemptible,omitempty" doc:"false: lux never takes the Run away on its own initiative: it is placed only on hosts that are not spot instances, and its host's disk-pressure guard never stops it (docs/runspec.md, Non-preemptible Runs). Requires a pool named by pool or poolId (422 pool_required), one with preemptible false (422 pool_preemptible); not with spot (422 invalid_spec). Its own timeout, idleTimeout and disk limit, a stop or terminate, and an operator's forced drain, pool removal or migrate still apply. Omitted: true."`
}

// NonPreemptible reports whether the Run opted out of preemption
// (placement.preemptible false).
func (s *RunSpec) NonPreemptible() bool {
	return s.Placement.Preemptible != nil && !*s.Placement.Preemptible
}

type Network struct {
	Egress []EgressRule `json:"egress,omitempty" yaml:"egress,omitempty"`
	Ports  []Port       `json:"ports,omitempty" yaml:"ports,omitempty"`
	// Unrestricted switches egress filtering off. Default deny otherwise.
	Unrestricted bool `json:"unrestricted,omitempty" yaml:"unrestricted,omitempty"`
}

type EgressRule struct {
	Host string `json:"host,omitempty" yaml:"host,omitempty"`
	CIDR string `json:"cidr,omitempty" yaml:"cidr,omitempty"`
}

type Port struct {
	Port int    `json:"port" yaml:"port"`
	Name string `json:"name" yaml:"name"`
}

type Sandbox struct {
	NestedContainers bool `json:"nestedContainers,omitempty" yaml:"nestedContainers,omitempty"`
	CgroupDelegation bool `json:"cgroupDelegation,omitempty" yaml:"cgroupDelegation,omitempty" doc:"Opt in to writable cgroup delegation for per-container limits. Default false; requires nestedContainers. Does not add host permissions."`
	ReadOnlyRoot     bool `json:"readOnlyRoot,omitempty" yaml:"readOnlyRoot,omitempty"`
}

type Artifacts struct {
	Paths []string `json:"paths,omitempty" yaml:"paths,omitempty"`
}

// Adapters lux knows. Each is a way to start, resume, steer and stop a
// workload; `generic` is a plain process.
var Adapters = map[string]AdapterInfo{
	"generic": {Steer: Steer{Lands: "next_step"}},
	"acp":     {Steer: Steer{Lands: "next_turn"}},
	"claude-code": {
		DefaultCommand: []string{"claude"},
		StatePaths:     []string{"$HOME/.claude"},
		Steer:          Steer{Lands: "next_step", Receipt: true},
	},
	"codex": {
		DefaultCommand: []string{"codex"},
		StatePaths:     []string{"$HOME/.codex"},
		Steer:          Steer{Lands: "next_step", Receipt: true},
	},
	"opencode": {
		DefaultCommand: []string{"opencode", "acp"},
		StatePaths:     []string{"$HOME/.local/share/opencode"},
		Steer:          Steer{Lands: "next_step", Receipt: true},
	},
	// Antigravity CLI over ACP: a second session/prompt joins the running
	// turn (read at its next step), with no receipt. Its conversations are
	// in ~/.gemini/antigravity-cli (docs/agent-protocols.md).
	"agy": {
		DefaultCommand: []string{"agy", "acp"},
		StatePaths:     []string{"$HOME/.gemini/antigravity-cli"},
		Steer:          Steer{Lands: "next_step"},
	},
}

type AdapterInfo struct {
	DefaultCommand []string
	// Paths the agent keeps its session in. A spec whose state volumes do not
	// cover them is rejected: it would break on the first resume.
	StatePaths []string
	Steer      Steer
}

// Steer is what an adapter does with input sent while the agent works.
type Steer struct {
	Lands   string `json:"lands" enum:"next_step,next_turn" doc:"When the agent reads input sent while it works: next_step, at its next model step (possibly within the running turn); next_turn, only once the running turn ends."`
	Receipt bool   `json:"receipt" doc:"The adapter can report when the agent read an input (a lux.input.consumed record, an input.consumed event). Each input's accepted record says whether it will: it will not for Codex below 0.155, Claude Code without msg_lifecycle_v1, OpenCode 2.x, or an opencode command lux did not build."`
}

// Duration marshals as a Go duration string ("4h", "90s").
type Duration struct{ time.Duration }

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		var n float64
		if err2 := json.Unmarshal(b, &n); err2 != nil {
			return err
		}
		d.Duration = time.Duration(n * float64(time.Second))
		return nil
	}
	return d.parse(s)
}
func (d *Duration) UnmarshalYAML(unmarshal func(any) error) error {
	var s string
	if err := unmarshal(&s); err != nil {
		return err
	}
	return d.parse(s)
}
func (d *Duration) parse(s string) error {
	if s == "" {
		d.Duration = 0
		return nil
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q", s)
	}
	d.Duration = v
	return nil
}

// OptionalDuration is a Duration that tells absent from 0: Set is false
// when the field was absent (or null), true for any value given, "0s"
// included. It marshals as Duration, and is omitted while unset.
type OptionalDuration struct {
	Duration
	Set bool
}

// SetDuration is an OptionalDuration holding d.
func SetDuration(d time.Duration) OptionalDuration {
	return OptionalDuration{Duration: Duration{d}, Set: true}
}

func (d OptionalDuration) IsZero() bool { return !d.Set }
func (d *OptionalDuration) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		*d = OptionalDuration{}
		return nil
	}
	if err := d.Duration.UnmarshalJSON(b); err != nil {
		return err
	}
	d.Set = true
	return nil
}
func (d *OptionalDuration) UnmarshalYAML(unmarshal func(any) error) error {
	if err := d.Duration.UnmarshalYAML(unmarshal); err != nil {
		return err
	}
	d.Set = true
	return nil
}

// Bytes accepts "8Gi", "512Mi", "1G", or a plain number of bytes.
type Bytes int64

func (b Bytes) MarshalJSON() ([]byte, error) { return json.Marshal(int64(b)) }
func (b *Bytes) UnmarshalJSON(data []byte) error {
	var n int64
	if err := json.Unmarshal(data, &n); err == nil {
		*b = Bytes(n)
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	return b.parse(s)
}
func (b *Bytes) UnmarshalYAML(unmarshal func(any) error) error {
	var s string
	if err := unmarshal(&s); err != nil {
		return err
	}
	return b.parse(s)
}

var bytesRe = regexp.MustCompile(`^([0-9]+(?:\.[0-9]+)?)\s*([KMGT]i?)?B?$`)

// ParseBytes reads a size as Bytes does: "8Gi", "8GiB", "512Mi", "1G", or
// a plain number of bytes.
func ParseBytes(s string) (Bytes, error) {
	var b Bytes
	err := b.parse(s)
	return b, err
}

// BytesText is n in binary units with one decimal ("4.1 GiB", "512 B"):
// how luxd, the runner and the CLI print a byte count.
func BytesText(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

func (b *Bytes) parse(s string) error {
	m := bytesRe.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return fmt.Errorf("invalid size %q", s)
	}
	f, _ := strconv.ParseFloat(m[1], 64)
	mult := map[string]float64{
		"": 1, "K": 1e3, "M": 1e6, "G": 1e9, "T": 1e12,
		"Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40,
	}[m[2]]
	*b = Bytes(f * mult)
	return nil
}

var (
	nameRe      = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.-]{0,62}$`)
	envRe       = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	volumeRe    = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)
	cacheNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
)

// DefaultGrace is a graceful stop's wait before SIGKILL, when unset.
const DefaultGrace = 30 * time.Second

// Defaults are the resources a Run gets when its spec leaves them unset.
// An operator sets them per luxd.
type Defaults struct {
	CPUs      float64
	Memory    Bytes
	Disk      Bytes
	Pids      int
	DiskGrace time.Duration
}

// BuiltinDefaults' DiskGrace is 0: a Run is stopped on its first sample
// over its disk.
var BuiltinDefaults = Defaults{CPUs: 2, Memory: 8 << 30, Disk: 20 << 30, Pids: 4096}

// Normalize validates the spec and fills defaults. It returns every problem
// at once so a caller can fix a spec in one round trip.
func (s *RunSpec) Normalize(d Defaults) error {
	var errs []string
	fail := func(f string, a ...any) { errs = append(errs, fmt.Sprintf(f, a...)) }

	if s.Sandbox.CgroupDelegation && !s.Sandbox.NestedContainers {
		fail("sandbox.cgroupDelegation: requires sandbox.nestedContainers: true")
	}
	if (s.Image.Ref == "") == (s.Image.Build == nil) {
		fail("image: exactly one of ref or build is required")
	}
	if b := s.Image.Build; b != nil {
		if strings.TrimSpace(b.Containerfile) == "" {
			fail("image.build.containerfile is required")
		}
		if b.Context != "" {
			fail("image.build.context is not supported yet: COPY and ADD have no build context")
		}
		if b.Cache != "" && !validCacheRepo(b.Cache) {
			fail("image.build.cache: need a repository with its registry and no tag, e.g. registry.example.com/team/lux-cache")
		}
	}

	w := &s.Workload
	if w.Adapter == "" {
		w.Adapter = "generic"
	}
	info, ok := Adapters[w.Adapter]
	if !ok {
		fail("workload.adapter: unknown adapter %q", w.Adapter)
	}
	if len(w.Command) == 0 {
		w.Command = info.DefaultCommand
	}
	if len(w.Command) == 0 {
		fail("workload.command is required for adapter %q", w.Adapter)
	}
	if w.Workdir != "" && !path.IsAbs(w.Workdir) {
		fail("workload.workdir must be absolute")
	}
	if w.TTY && w.Adapter != "generic" {
		fail("workload.tty is only for generic workloads: agent adapters own their stdio")
	}
	if w.IdleTimeout.Duration != 0 {
		if w.Adapter == "generic" {
			fail("workload.idleTimeout: requires an agent adapter (acp, claude-code, codex, opencode or agy); generic reports no activity")
		}
		if w.IdleTimeout.Duration < time.Minute || w.IdleTimeout.Duration > 24*time.Hour {
			fail("workload.idleTimeout: must be 0 (disabled) or between 1m and 24h")
		}
	}
	if w.Grace.Duration < 0 {
		fail("workload.grace must not be negative")
	}
	if w.Grace.Duration == 0 {
		w.Grace.Duration = DefaultGrace
	}
	if b := w.BeforeStop; b != nil {
		if len(b.Command) == 0 {
			fail("workload.beforeStop.command is required")
		}
		if b.Timeout.Duration < 0 {
			fail("workload.beforeStop.timeout must not be negative")
		}
		if b.Timeout.Duration == 0 {
			// The default fits whatever grace there is and leaves the
			// workload half of it, as a preemption does; only a timeout
			// someone set can be too long.
			b.Timeout.Duration = min(DefaultBeforeStopTimeout, w.Grace.Duration/2)
		} else if b.Timeout.Duration > w.Grace.Duration {
			fail("workload.beforeStop.timeout (%s) must not exceed workload.grace (%s): the hook runs inside the stop's grace", b.Timeout.Duration, w.Grace.Duration)
		}
	}

	for k := range s.Env {
		if !envRe.MatchString(k) {
			fail("env: invalid name %q", k)
		}
		if strings.HasPrefix(k, "LUX_") {
			fail("env: %q: the LUX_ prefix is reserved", k)
		}
	}

	if s.Registry != nil {
		if s.Registry.Access == nil {
			fail("registry.access is required in registry")
		} else {
			canon, problems := s.Registry.Access.Canonical("registry.access")
			if len(problems) == 0 {
				problems = canon.PushOutsideRead("registry.access")
			}
			errs = append(errs, problems...)
			if len(problems) == 0 {
				s.Registry.Access = &canon
			}
		}
	}

	seen := map[string]bool{}
	for i := range s.Secrets {
		sec := &s.Secrets[i]
		if seen[sec.Name] {
			fail("secrets: duplicate %q", sec.Name)
		}
		seen[sec.Name] = true
		errs = append(errs, s.normalizeSecret(fmt.Sprintf("secrets[%d]", i), sec)...)
	}

	regs := map[string]bool{}
	for i, a := range s.Image.RegistryAuth {
		if !ValidRegistry(a.Registry) {
			fail("image.registryAuth[%d].registry: need a host with an optional port (ghcr.io, 10.0.0.5:5000), no scheme or path", i)
		}
		if regs[strings.ToLower(a.Registry)] {
			fail("image.registryAuth: duplicate registry %q", a.Registry)
		}
		regs[strings.ToLower(a.Registry)] = true
		if !seen[a.Secret] {
			fail("image.registryAuth[%d].secret: no secret named %q", i, a.Secret)
		}
	}

	vols := map[string]bool{}
	for i := range s.Volumes {
		v := &s.Volumes[i]
		if v.Kind != "cache" && !volumeRe.MatchString(v.Name) {
			fail("volumes[%d]: invalid name %q (lowercase, digits, - and _)", i, v.Name)
		}
		if vols[v.Name] {
			fail("volumes: duplicate %q", v.Name)
		}
		vols[v.Name] = true
		v.Path = path.Clean(v.Path)
		if !path.IsAbs(v.Path) || v.Path == "/" {
			fail("volumes[%d]: path must be absolute and not /", i)
		}
		if strings.HasPrefix(v.Path, "/.lux") {
			fail("volumes[%d]: /.lux is reserved", i)
		}
		if v.Kind == "" {
			v.Kind = "state"
		}
		if v.Kind != "state" && v.Kind != "ephemeral" && v.Kind != "cache" {
			fail("volumes[%d].kind must be state, ephemeral or cache", i)
		}
		if v.Kind == "cache" {
			if !cacheNameRe.MatchString(v.Name) {
				fail("volumes[%d].name: invalid cache name %q (lowercase, digits, ., - and _, 1-63 characters)", i, v.Name)
			}
			if strings.HasPrefix(v.Path, "$LUX_INPUTS") || v.Path == RuntimeInputsDir || strings.HasPrefix(v.Path, RuntimeInputsDir+"/") {
				fail("volumes[%d]: cache path %s cannot contain $LUX_INPUTS", i, v.Path)
			}
			if strings.HasPrefix(v.Path, "/.lux") {
				fail("volumes[%d]: cache path %s is reserved", i, v.Path)
			}
		}
	}

	home := "/home/agent"
	if w.User == "root" {
		home = "/root"
	}
	for i, v := range s.Volumes {
		if v.Kind != "cache" {
			continue
		}
		for _, other := range s.Volumes {
			if other.Kind == "state" && (Under(v.Path, other.Path) || Under(other.Path, v.Path)) {
				fail("volumes[%d]: cache path %s overlaps state volume %q at %s", i, v.Path, other.Name, other.Path)
			}
		}
		for _, session := range info.StatePaths {
			want := path.Clean(strings.ReplaceAll(session, "$HOME", home))
			if Under(want, v.Path) || Under(v.Path, want) {
				fail("volumes[%d]: cache path %s overlaps adapter session path %s, which must be state", i, v.Path, want)
			}
		}
	}

	if s.Git != nil {
		names := map[string]bool{}
		for i := range s.Git.Repositories {
			r := &s.Git.Repositories[i]
			if !volumeRe.MatchString(r.Name) || names[r.Name] {
				fail("git.repositories[%d]: invalid or duplicate name %q", i, r.Name)
			}
			names[r.Name] = true
			if r.From != nil && (r.From.Run == "" || r.From.Repo == "") {
				fail("git.repositories[%d].from needs run and repo", i)
			}
			if r.URL == "" && r.From == nil {
				fail("git.repositories[%d].url is required (or use from)", i)
			} else if u, err := url.Parse(r.URL); err == nil && u.User != nil {
				// It would end up in the checkout's config, the snapshot and
				// logs: credentials go through `credential`, never the URL.
				fail("git.repositories[%d].url must not carry credentials: use credential: <secret name>", i)
			} else if r.URL != "" {
				if problem := GitRemoteProblem(r.URL); problem != "" {
					fail("git.repositories[%d].url: %s", i, problem)
				}
			}
			if r.Ref == "" {
				r.Ref = "HEAD"
			}
			if r.Path == "" {
				r.Path = "/workspace/repos/" + r.Name
			}
			// The runner writes the checkout's path into git files (a
			// line of objects/info/alternates): a control character in it
			// could add lines of the tenant's choosing.
			if strings.ContainsFunc(r.Path, func(c rune) bool { return c < 0x20 || c == 0x7f }) {
				fail("git.repositories[%d].path %q must not contain control characters", i, r.Path)
			}
			r.Path = path.Clean(r.Path)
			for j, v := range s.Volumes {
				if v.Kind == "cache" && (Under(r.Path, v.Path) || Under(v.Path, r.Path)) {
					fail("volumes[%d]: cache path %s overlaps repository path %s, which must be state", j, v.Path, r.Path)
				}
			}
			if v := s.volumeFor(r.Path); v == nil || v.Kind != "state" {
				fail("git.repositories[%d]: %s is not on a state volume, so the checkout would not survive a stop", i, r.Path)
			}
			if r.Credential != "" && !seen[r.Credential] {
				fail("git.repositories[%d].credential: no secret named %q", i, r.Credential)
			}
		}
		if s.Git.Push != nil && s.Git.Push.Branch == "" {
			fail("git.push.branch is required")
		}
	}
	s.normalizeMCP(seen, fail)
	// Git and registry credentials are the runner's, never the
	// container's. (The shim still gets every value, to redact, and to
	// value MCP headers from; no header may name one.)
	for i := range s.Secrets {
		if s.isGitCredential(s.Secrets[i].Name) || s.isRegistryCredential(s.Secrets[i].Name) {
			s.Secrets[i].RunnerOnly = true
		}
	}

	for _, p := range info.StatePaths {
		want := strings.ReplaceAll(p, "$HOME", home)
		if s.stateVolumeFor(want) == nil {
			fail("volumes: adapter %q keeps its session in %s, which must be on a state volume", w.Adapter, want)
		}
	}

	r := &s.Resources
	if r.CPUs == 0 {
		r.CPUs = d.CPUs
	}
	if r.Memory == 0 {
		r.Memory = d.Memory
	}
	if r.Pids == 0 {
		r.Pids = int64(d.Pids)
	}
	if r.Disk == 0 {
		r.Disk = d.Disk
	}
	if !r.DiskGrace.Set {
		r.DiskGrace = SetDuration(d.DiskGrace)
	}
	errs = append(errs, r.Problems()...)
	if s.Timeout.Duration < 0 {
		fail("timeout must not be negative")
	}
	if s.Spot {
		if s.NonPreemptible() {
			fail("spot: a spot Run is preempted by design: not with placement.preemptible false")
		}
		if s.ResumePolicy == "" {
			s.ResumePolicy = ResumeNever
		} else if s.ResumePolicy != ResumeNever {
			fail("resumePolicy: spot Runs require never (or omit resumePolicy), got %q", s.ResumePolicy)
		}
	} else {
		switch s.ResumePolicy {
		case "", ResumeAuto, ResumeRestart, ResumeManual, ResumeNever, ResumeTransient:
		default:
			fail("resumePolicy: must be auto, restart, manual, never or transient, got %q", s.ResumePolicy)
		}
	}
	for i, e := range s.Network.Egress {
		if (e.Host == "") == (e.CIDR == "") {
			fail("network.egress[%d]: exactly one of host or cidr", i)
		}
		if strings.Contains(e.Host, "*") && !validWildcard(e.Host) {
			if j := strings.IndexAny(e.Host, ":/"); j > 0 && validWildcard(e.Host[:j]) {
				fail("network.egress[%d]: a wildcard is a domain only, without a port or path", i)
			} else {
				fail(`network.egress[%d]: a wildcard is "*." then a domain of at least two labels, e.g. *.example.com`, i)
			}
		}
	}
	ports := map[string]bool{}
	for i, p := range s.Network.Ports {
		if p.Port < 1 || p.Port > 65535 || p.Name == "" || ports[p.Name] {
			fail("network.ports[%d]: need a port 1-65535 and a unique name", i)
		}
		ports[p.Name] = true
		if j := p.Port - ServiceBasePort; j >= 0 && j < len(s.Workload.Services) && s.Workload.Services[j].Loopback {
			fail("network.ports[%d]: %d is service %q's loopback port", i, p.Port, s.Workload.Services[j].Name)
		}
		if s.registryProxyPort(p.Port) {
			fail("network.ports[%d]: %d is the registry proxy's port (registry.access)", i, p.Port)
		}
	}
	servers := map[string]bool{}
	for i, sv := range s.Workload.Servers {
		for _, e := range s.ValidateServer(fmt.Sprintf("workload.servers[%d]", i), sv) {
			fail("%s", e)
		}
		if servers[sv.Name] {
			fail("workload.servers: duplicate name %q", sv.Name)
		}
		servers[sv.Name] = true
	}
	for i, p := range s.Artifacts.Paths {
		if !path.IsAbs(p) {
			fail("artifacts.paths[%d]: must be absolute", i)
		}
	}

	if len(errs) > 0 {
		return &ValidationError{Problems: errs}
	}
	return nil
}

// AddRepositories adds repositories to a stored (normalized) spec on
// resume, each marked as added by requestID, and declares any credential
// not yet among its secrets (without a value: it comes with the resume, and
// Normalize makes it runner-only, as: none). Returns the secrets it
// declared; the spec is normalized again, so a new name must be unique.
func (s *RunSpec) AddRepositories(repos []Repository, requestID string, d Defaults) ([]string, error) {
	if s.Git == nil {
		s.Git = &Git{}
	}
	// What the Run had before this resume: a secret it already exposes to
	// the workload can't become a credential (it would leave the container
	// mid-Run). One declared here, for several added repositories, can.
	existing := map[string]bool{}
	for _, sec := range s.Secrets {
		existing[sec.Name] = true
	}
	declared := map[string]bool{}
	var added, errs []string
	for i, r := range repos {
		r.AddedBy = requestID
		s.Git.Repositories = append(s.Git.Repositories, r)
		c := r.Credential
		switch {
		case c == "" || declared[c]:
		case !existing[c]:
			declared[c] = true
			s.Secrets = append(s.Secrets, Secret{Name: c})
			added = append(added, c)
		case !s.runnerOnly(c):
			// The container has it already: as a credential it would leave
			// the container mid-Run, and a credential is never in it.
			errs = append(errs, fmt.Sprintf("git.repositories[%d].credential: %q is a secret the workload sees: use a secret of its own", i, c))
		}
	}
	err := s.Normalize(d)
	if len(errs) > 0 {
		ve := &ValidationError{Problems: errs}
		if e, ok := err.(*ValidationError); ok {
			ve.Problems = append(ve.Problems, e.Problems...)
		}
		return nil, ve
	}
	return added, err
}

func (s *RunSpec) runnerOnly(name string) bool {
	i := slices.IndexFunc(s.Secrets, func(sec Secret) bool { return sec.Name == name })
	return i >= 0 && s.Secrets[i].RunnerOnly
}

// DropRepository removes a repository added by requestID (one whose clone
// failed); reports whether it was there. Its credential leaves the secrets
// too when nothing else in the spec uses it (another repository, registry
// auth, a header), and is returned so the caller drops its ref. The name is
// kept in Git.DroppedCredentials: ResumeSecrets never declares a value
// re-supplied under it as one the container sees.
func (s *RunSpec) DropRepository(name, requestID string) (dropped bool, credential string) {
	if s.Git == nil || requestID == "" {
		return false, ""
	}
	i := slices.IndexFunc(s.Git.Repositories, func(r Repository) bool { return r.Name == name && r.AddedBy == requestID })
	if i < 0 {
		return false, ""
	}
	c := s.Git.Repositories[i].Credential
	s.Git.Repositories = slices.Delete(s.Git.Repositories, i, i+1)
	// Only a runner-only secret: one the container sees is never removed
	// behind the workload's back.
	if c == "" || s.onlyCredential(c) || !s.runnerOnly(c) {
		return true, ""
	}
	s.Secrets = slices.DeleteFunc(s.Secrets, func(sec Secret) bool { return sec.Name == c })
	if !slices.Contains(s.Git.DroppedCredentials, c) {
		s.Git.DroppedCredentials = append(s.Git.DroppedCredentials, c)
	}
	return true, c
}

// droppedCredential reports whether name was a credential DropRepository
// took out of the secrets.
func (s *RunSpec) droppedCredential(name string) bool {
	return s.Git != nil && slices.Contains(s.Git.DroppedCredentials, name)
}

// normalizeSecret checks one secret's name and placement (at names it in
// the messages) and defaults its as: env, or none for a secret used only
// as a credential or header. Uniqueness is the caller's.
func (s *RunSpec) normalizeSecret(at string, sec *Secret) []string {
	var errs []string
	if !nameRe.MatchString(sec.Name) {
		errs = append(errs, fmt.Sprintf("%s: invalid name %q", at, sec.Name))
	}
	if strings.HasPrefix(sec.Name, ReservedSecretPrefix) {
		errs = append(errs, fmt.Sprintf("%s: %q: the %s prefix is reserved", at, sec.Name, ReservedSecretPrefix))
	}
	if sec.As == "" {
		sec.As = "env"
		if s.onlyCredential(sec.Name) {
			sec.As = "none"
		}
	}
	switch sec.As {
	case "none":
	case "env":
		if !envRe.MatchString(sec.Name) {
			errs = append(errs, fmt.Sprintf("%s: %q is not a valid environment variable name", at, sec.Name))
		}
	case "file":
		if !path.IsAbs(sec.Path) {
			errs = append(errs, fmt.Sprintf("%s: %q: file secrets need an absolute path", at, sec.Name))
		}
	default:
		errs = append(errs, fmt.Sprintf("%s: %q: as must be env, file or none", at, sec.Name))
	}
	return errs
}

// ResumeSecrets applies a resume's secrets to a stored (normalized) spec,
// after AddRepositories (whose new credentials are then the spec's, not
// declared here). Each supplied secret whose name the spec lacks is
// declared, checked as at submit and stored without its value, except a
// name in Git.DroppedCredentials: never declared, and refused with as env
// or file. Each name in remove leaves the spec. Removing a name the spec
// lacks, a credential (git, registry or header), a name also supplied, or
// the credential of a repository in repos (those this resume adds) is
// refused. Returns the names declared; on any problem, the spec is
// unchanged.
func (s *RunSpec) ResumeSecrets(supplied []Secret, remove []string, repos []Repository, d Defaults) ([]string, error) {
	has := map[string]bool{}
	for _, sec := range s.Secrets {
		has[sec.Name] = true
	}
	var errs, declared []string
	var adding []Secret
	seen := map[string]bool{}
	for i, sec := range supplied {
		if has[sec.Name] {
			continue
		}
		if s.droppedCredential(sec.Name) {
			// A value handed over as a git credential never enters the
			// container: a client still sending it declares nothing.
			if sec.As != "" && sec.As != "none" {
				errs = append(errs, fmt.Sprintf("secrets[%d]: %q was a git credential: use a secret of its own", i, sec.Name))
			}
			continue
		}
		if seen[sec.Name] {
			errs = append(errs, fmt.Sprintf("secrets: duplicate %q", sec.Name))
			continue
		}
		seen[sec.Name] = true
		n := Secret{Name: sec.Name, As: sec.As, Path: sec.Path}
		errs = append(errs, s.normalizeSecret(fmt.Sprintf("secrets[%d]", i), &n)...)
		adding = append(adding, n)
		declared = append(declared, n.Name)
	}
	removing := map[string]bool{}
	for _, name := range remove {
		at := fmt.Sprintf("removeSecrets: %q", name)
		switch {
		case removing[name]:
			errs = append(errs, fmt.Sprintf("removeSecrets: duplicate %q", name))
		case slices.ContainsFunc(supplied, func(sec Secret) bool { return sec.Name == name }):
			errs = append(errs, at+" is also in secrets: supply it or remove it, not both")
		case slices.ContainsFunc(repos, func(r Repository) bool { return r.Credential == name }):
			errs = append(errs, at+" is the credential of a repository this resume adds")
		case !has[name]:
			errs = append(errs, at+": the Run has no such secret")
		case s.isGitCredential(name):
			errs = append(errs, at+" is a git credential: its repository needs it")
		case s.isRegistryCredential(name):
			errs = append(errs, at+" is a registry credential: image.registryAuth needs it")
		case s.onlyCredential(name):
			errs = append(errs, at+" values an MCP server's or service's header")
		}
		removing[name] = true
	}
	if len(errs) > 0 {
		return nil, &ValidationError{Problems: errs}
	}
	if len(adding) == 0 && len(removing) == 0 {
		return nil, nil
	}
	next := *s
	next.Secrets = slices.DeleteFunc(slices.Clone(s.Secrets), func(sec Secret) bool { return removing[sec.Name] })
	next.Secrets = append(next.Secrets, adding...)
	if err := next.Normalize(d); err != nil {
		return nil, err
	}
	*s = next
	return declared, nil
}

// headerRe is an HTTP header name: RFC 9110 token characters.
var headerRe = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")

func (s *RunSpec) normalizeMCP(secrets map[string]bool, fail func(string, ...any)) {
	names := map[string]bool{}
	for i := range s.Workload.MCPServers {
		m := &s.Workload.MCPServers[i]
		at := fmt.Sprintf("workload.mcpServers[%d]", i)
		if m.Service != "" {
			// Its service's URL, egress and headers are checked as the
			// service's; the agent gets only the loopback address.
			if !volumeRe.MatchString(m.Name) {
				fail("%s: invalid name %q (lowercase, digits, - and _)", at, m.Name)
			}
			if m.URL != "" || len(m.Headers) > 0 {
				fail("%s: service replaces url and headers: give one or the other", at)
			}
			if s.ServicePort(m.Service) == 0 {
				fail("%s.service: no service %q with loopback: true", at, m.Service)
			}
			// No path: the service's URL as it is.
			if m.Path != "" && (!strings.HasPrefix(m.Path, "/") || strings.ContainsAny(m.Path, "?# ") || slices.Contains(strings.Split(m.Path, "/"), "..")) {
				fail("%s.path: need an absolute path, no query and no ..", at)
			}
		} else {
			if m.Path != "" {
				fail("%s.path: only with service", at)
			}
			s.normalizeEndpoint(at, "MCP server", m.Name, m.URL, m.Headers, secrets, fail)
		}
		if names[m.Name] {
			fail("workload.mcpServers: duplicate name %q", m.Name)
		}
		names[m.Name] = true
	}
	names = map[string]bool{}
	for i, v := range s.Workload.Services {
		s.normalizeEndpoint(fmt.Sprintf("workload.services[%d]", i), "service", v.Name, v.URL, v.Headers, secrets, fail)
		// Unique as their environment variable (LUX_SERVICE_<NAME>, - as _)
		// names them too: my-svc and my_svc would be the same.
		key := strings.ReplaceAll(v.Name, "-", "_")
		if names[key] {
			fail("workload.services: duplicate name %q (- and _ are the same in LUX_SERVICE_*)", v.Name)
		}
		names[key] = true
	}
}

// normalizeEndpoint checks one MCP server or service: an http(s) URL with
// no credentials, headers valued from secrets (never a git credential), and
// egress that allows its host.
func (s *RunSpec) normalizeEndpoint(at, what, name, rawURL string, headers []MCPHeader, secrets map[string]bool, fail func(string, ...any)) {
	if !volumeRe.MatchString(name) {
		fail("%s: invalid name %q (lowercase, digits, - and _)", at, name)
	}
	u, err := url.Parse(rawURL)
	switch {
	case err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "":
		fail("%s.url: need an http or https URL with a host", at)
		return
	case u.User != nil:
		// It would be stored with the spec: header values come from secrets.
		fail("%s.url must not carry credentials: use headers with a secret", at)
	}
	hdrs := map[string]bool{}
	for j, h := range headers {
		if !headerRe.MatchString(h.Name) {
			fail("%s.headers[%d]: invalid header name %q", at, j, h.Name)
		}
		if hdrs[strings.ToLower(h.Name)] {
			fail("%s.headers[%d]: duplicate header %q", at, j, h.Name)
		}
		hdrs[strings.ToLower(h.Name)] = true
		if !secrets[h.Secret] {
			fail("%s.headers[%d].secret: no secret named %q", at, j, h.Secret)
		} else if s.isGitCredential(h.Secret) {
			// The header would put it in the container, where a git
			// credential never is.
			fail("%s.headers[%d].secret: %q is a git credential, which never enters the container: use another secret", at, j, h.Secret)
		} else if s.isRegistryCredential(h.Secret) {
			fail("%s.headers[%d].secret: %q is a registry credential, which never enters the container: use another secret", at, j, h.Secret)
		}
	}
	if !s.Network.Unrestricted && !s.Network.allows(u.Hostname()) {
		fail("%s: network.egress does not allow %s %q at %s: add an egress rule for it (host: for a name, cidr: for an address)", at, what, name, u.Hostname())
	}
}

// ReservedSecretPrefix names files lux itself writes on the secrets tmpfs
// (adapters' credential and config files): no secret may use it.
const ReservedSecretPrefix = "lux-"

// onlyCredential reports whether a secret is used as a git or registry
// credential or an MCP server's or service's header and is referenced
// nowhere else a spec can name it.
func (s *RunSpec) onlyCredential(name string) bool {
	if s.isGitCredential(name) || s.isRegistryCredential(name) {
		return true
	}
	var headers []MCPHeader
	for _, m := range s.Workload.MCPServers {
		headers = append(headers, m.Headers...)
	}
	for _, v := range s.Workload.Services {
		headers = append(headers, v.Headers...)
	}
	return slices.ContainsFunc(headers, func(h MCPHeader) bool { return h.Secret == name })
}

func (s *RunSpec) isGitCredential(name string) bool {
	return s.Git != nil && slices.ContainsFunc(s.Git.Repositories, func(r Repository) bool { return r.Credential == name })
}

func (s *RunSpec) isRegistryCredential(name string) bool {
	return slices.ContainsFunc(s.Image.RegistryAuth, func(a RegistryAuth) bool { return a.Secret == name })
}

// ValidRegistry is a registry as auth.json keys it: a lowercase host name
// or IPv4 address, and an optional port. Not the runner's own host: its
// pulls and pushes go out from the host, outside the Run's egress rules.
func ValidRegistry(r string) bool {
	host, port, hasPort := strings.Cut(r, ":")
	if hasPort {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 || port != strconv.Itoa(n) {
			return false
		}
	}
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return false
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Is4() && !runnerLocalIP(ip)
	}
	return hostLabelsRe.MatchString(host)
}

// runnerLocalIP: an address that, dialed by the runner, reaches the host
// itself or its link (a metadata service at 169.254.169.254), not the
// internet or the Run's private network.
func runnerLocalIP(ip netip.Addr) bool {
	ip = ip.Unmap()
	return ip.IsLoopback() || ip.IsUnspecified() || ip.IsLinkLocalUnicast()
}

// GitRemoteProblem is why the runner will not fetch from or push to a git
// repository's url, or "". The runner runs git as root on the host, outside
// the Run's egress rules, and passes credentials only as an HTTP header:
// so http or https only (not a path or file://, which read the host's own
// repositories; not ext::, which runs a command; not ssh or git), with a
// host that is not literally localhost or a loopback, link-local or
// unspecified address. It does not check the IPs a hostname resolves to.
// Used by Normalize and again by the runner for stored specs.
func GitRemoteProblem(raw string) string {
	// The scheme literally, as git reads it: git picks its transport from
	// the string, not from what Go makes of it.
	if !strings.HasPrefix(raw, "http:") && !strings.HasPrefix(raw, "https:") {
		return "need an http or https URL (no local path, file://, ssh, git:// or ext::)"
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "malformed HTTP(S) URL: invalid URL syntax"
	}
	if !strings.HasPrefix(raw, u.Scheme+"://") || u.Opaque != "" {
		return "malformed HTTP(S) URL: expected http:// or https:// with a host"
	}
	host := u.Hostname()
	if strings.TrimSuffix(host, ".") == "" {
		return "malformed HTTP(S) URL: missing host"
	}
	if u.User != nil {
		return "must not carry credentials: use credential: <secret name>"
	}
	// Check before case folding: Go and Git's HTTP client need not
	// interpret a Unicode hostname the same way.
	for i := 0; i < len(host); i++ {
		if host[i] >= 0x80 {
			return "the host must be ASCII: use Punycode for internationalized names"
		}
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return "the host must not be localhost: the runner fetches from the host itself, outside the Run's egress rules"
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if runnerLocalIP(ip) {
			return "the host must not be a loopback, link-local or unspecified address: the runner fetches from the host itself, outside the Run's egress rules"
		}
		return ""
	}
	// A name whose last label is a number is an IPv4 address in one of the
	// forms the resolver also takes (127.1, 2130706433, 0x7f.1, 0177.0.0.1):
	// only the dotted quad is checked, so only it is accepted. No top-level
	// domain is numeric.
	labels := strings.Split(host, ".")
	if last := labels[len(labels)-1]; last != "" && (strings.Trim(last, "0123456789") == "" || strings.HasPrefix(last, "0x")) {
		return "write an IPv4 host as a dotted quad (10.0.0.5)"
	}
	return ""
}

// validCacheRepo is a repository with its registry (see ValidRegistry)
// and a path, and no tag or digest.
func validCacheRepo(repo string) bool {
	reg, path, ok := strings.Cut(repo, "/")
	// The registry must be named as one (a dot or a port), or it would
	// read as a Docker Hub path.
	named := strings.ContainsAny(reg, ".:")
	return ok && named && ValidRegistry(reg) && repoPathRe.MatchString(path)
}

var (
	hostLabelsRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*$`)
	repoPathRe   = regexp.MustCompile(`^[a-z0-9]+([._-]+[a-z0-9]+)*(/[a-z0-9]+([._-]+[a-z0-9]+)*)*$`)
)

// IsWildcard reports whether a host rule is the wildcard form, *.<domain>.
func (r EgressRule) IsWildcard() bool { return strings.HasPrefix(r.Host, "*.") }

// Matches reports whether a host rule covers name: equal to it, or, for
// *.<domain>, a valid hostname with one or more labels before <domain>
// (not <domain> itself). Case-insensitive; trailing dots are ignored.
func (r EgressRule) Matches(name string) bool { return HostMatches(r.Host, name) }

// NormalHost is a hostname as rules and lookups compare it: lowercased,
// with no trailing dot.
func NormalHost(s string) string { return strings.TrimSuffix(strings.ToLower(s), ".") }

// HostMatches is EgressRule.Matches for a host rule's text. An invalid
// wildcard matches nothing.
func HostMatches(rule, name string) bool {
	rule = NormalHost(rule)
	name = NormalHost(name)
	if rule == "" {
		return false
	}
	if !strings.HasPrefix(rule, "*.") {
		return rule == name
	}
	suffix, ok := WildcardSuffix(rule)
	return ok && SuffixMatches(suffix, name)
}

// WildcardSuffix is a valid wildcard rule's ".<domain>", lowercased, for
// SuffixMatches; ok is false for anything else.
func WildcardSuffix(rule string) (suffix string, ok bool) {
	rule = NormalHost(rule)
	if !validWildcard(rule) {
		return "", false
	}
	return rule[1:], true
}

// SuffixMatches is the wildcard half of HostMatches, for a suffix from
// WildcardSuffix and a lowercased name with no trailing dot: one or more
// valid labels before suffix. Never an IP literal, which no lookup
// produces. The cheap checks run first: the runner calls this under its
// lock for every refused lookup.
func SuffixMatches(suffix, name string) bool {
	if len(name) <= len(suffix) || !strings.HasSuffix(name, suffix) {
		return false
	}
	if _, err := netip.ParseAddr(name); err == nil {
		return false
	}
	return hostLabelsRe.MatchString(name)
}

// validWildcard: "*." then a hostname of at least two labels, so a rule
// cannot cover a whole top-level domain, and not ending in a numeric
// label, so it cannot cover IP literals.
func validWildcard(rule string) bool {
	d, ok := strings.CutPrefix(NormalHost(rule), "*.")
	if !ok || !strings.Contains(d, ".") || !hostLabelsRe.MatchString(d) {
		return false
	}
	last := d[strings.LastIndex(d, ".")+1:]
	return strings.Trim(last, "0123456789") != ""
}

// allows reports whether an egress rule covers host: a hostname a host
// rule matches, or an address in a cidr rule. The runner's firewall
// enforces the rest (what a name resolves to).
func (n Network) allows(host string) bool {
	ip, ipErr := netip.ParseAddr(host)
	for _, e := range n.Egress {
		if e.Host != "" && e.Matches(host) {
			return true
		}
		if p, err := netip.ParsePrefix(e.CIDR); err == nil && ipErr == nil && p.Contains(ip.Unmap()) {
			return true
		}
	}
	return false
}

// Under reports whether container path p is root or inside it. Both are
// clean absolute paths; "/" holds every path.
func Under(p, root string) bool {
	return p == root || root == "/" || strings.HasPrefix(p, root+"/")
}

// volumeFor is the volume a path is on: the most specific one, as mounts
// nest (a volume at /workspace/repos hides /workspace's files there).
func (s *RunSpec) volumeFor(p string) *Volume {
	var best *Volume
	for i := range s.Volumes {
		v := &s.Volumes[i]
		if Under(p, v.Path) && (best == nil || len(v.Path) > len(best.Path)) {
			best = v
		}
	}
	return best
}

func (s *RunSpec) stateVolumeFor(p string) *Volume {
	if v := s.volumeFor(p); v != nil && v.Kind == "state" {
		return v
	}
	return nil
}

// ValidationError lists every problem found in a spec.
type ValidationError struct{ Problems []string }

func (e *ValidationError) Error() string { return "invalid spec: " + strings.Join(e.Problems, "; ") }

// SecretRef is what is stored about a secret: never its value.
type SecretRef struct {
	Name        string `json:"name"`
	Fingerprint string `json:"fingerprint"`
}

// Fingerprint identifies a value without revealing it. Salted with the name
// so equal values under different names do not look alike.
func Fingerprint(name, value string) string {
	h := sha256.Sum256([]byte("lux-secret\x00" + name + "\x00" + value))
	return hex.EncodeToString(h[:8])
}

// SplitSecrets returns the stored form of the spec (without secret values,
// nor resources.size, a request luxd resolves at submit), the stored refs,
// and the values by name.
func (s RunSpec) SplitSecrets() (RunSpec, []SecretRef, map[string]string) {
	s.Resources.Size = ""
	refs := make([]SecretRef, 0, len(s.Secrets))
	values := map[string]string{}
	stripped := make([]Secret, len(s.Secrets))
	for i, sec := range s.Secrets {
		refs = append(refs, SecretRef{Name: sec.Name, Fingerprint: Fingerprint(sec.Name, sec.Value)})
		values[sec.Name] = sec.Value
		sec.Value = ""
		stripped[i] = sec
	}
	s.Secrets = stripped
	sort.Slice(refs, func(i, j int) bool { return refs[i].Name < refs[j].Name })
	return s, refs, values
}

// From is a Containerfile's `FROM [--flag=v ...] image [AS name]` line.
type From struct {
	Flags []string
	Image string
	Name  string
}

// ParseFrom reads a FROM line; ok is false for any other line.
func ParseFrom(line string) (From, bool) {
	fields := strings.Fields(line)
	if len(fields) < 2 || !strings.EqualFold(fields[0], "FROM") {
		return From{}, false
	}
	var f From
	rest := fields[1:]
	for len(rest) > 0 && strings.HasPrefix(rest[0], "--") {
		f.Flags = append(f.Flags, rest[0])
		rest = rest[1:]
	}
	if len(rest) == 0 {
		return From{}, false
	}
	f.Image = rest[0]
	if len(rest) == 3 && strings.EqualFold(rest[1], "AS") {
		f.Name = rest[2]
	}
	return f, true
}

// With is the line with another image.
func (f From) With(image string) string {
	parts := append([]string{"FROM"}, f.Flags...)
	parts = append(parts, image)
	if f.Name != "" {
		parts = append(parts, "AS", f.Name)
	}
	return strings.Join(parts, " ")
}
