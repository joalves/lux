package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
)

// Syncing a Run's checkouts to new commits (a resume's sync, or
// MsgSync while it runs). The runner fetches each ref through the host's
// mirror with its credential and writes a bundle of it on the Run's
// runtime volume; `lux-shim sync`, as the workload user in the container,
// moves the checkout (shim/sync.go has the rule). The runner never runs
// git in the checkout, and no credential enters the container. Each
// repository's outcome is a git.sync event.

const syncDir = "sync" // on the runtime volume: /.lux/run/sync/<syncSubdir>

// shimKnowsSyncModes asks the lux-shim at path whether it applies a sync's
// mode: it syncs a checkout that does not exist in mode SyncModeProbe. One
// that knows modes fails it naming that mode; an older one names none.
// Nothing is touched either way. A shim that does not answer within the
// probe's deadline (probeShim) does not know them.
func shimKnowsSyncModes(path string) bool {
	args := proto.SyncArgs{Repos: []proto.SyncRepo{{Name: "probe", Path: "/nonexistent/lux-sync-probe", Mode: proto.SyncModeProbe}}}
	out, ok := probeShim(path, "sync", string(proto.Marshal(args)))
	var res []proto.SyncResult
	if !ok || json.Unmarshal(out, &res) != nil {
		return false
	}
	return len(res) == 1 && res[0].Mode == proto.SyncModeProbe
}

// shimCapabilities asks the lux-shim at path for its capabilities
// (proto.ShimCapabilitiesCmd). An older shim has no such subcommand (it
// fails, or starts as PID 1 without its config and exits), so it lists none.
func shimCapabilities(path string) []string {
	out, ok := probeShim(path, proto.ShimCapabilitiesCmd)
	var caps []string
	if !ok || json.Unmarshal(out, &caps) != nil {
		return nil
	}
	return caps
}

// shimKnowsReclaim: the lux-shim at path lists proto.ShimCapReclaim, so it
// signals a spot reclamation at once and skips beforeStop.
func shimKnowsReclaim(path string) bool {
	return slices.Contains(shimCapabilities(path), proto.ShimCapReclaim)
}

// shimKnowsOCIDefaults: the lux-shim at path lists
// proto.ShimCapOCIDefaults, so it can be delegated nested Runs' precreate hook.
func shimKnowsOCIDefaults(path string) bool {
	return slices.Contains(shimCapabilities(path), proto.ShimCapOCIDefaults)
}

// shimKnowsRegistry: the lux-shim at path serves the registry proxy.
func shimKnowsRegistry(path string) bool {
	return slices.Contains(shimCapabilities(path), proto.ShimCapRegistry)
}

// probeShim runs the lux-shim at path with args and returns its stdout,
// ok when it exited 0. One that does not answer within the deadline is
// killed with its process group; its output is waited for no longer than
// WaitDelay after (a descendant that escaped the group cannot hold it open).
func probeShim(path string, args ...string) ([]byte, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 2 * time.Second
	out, err := cmd.Output()
	return out, err == nil
}

// oldShim is a safe-mode sync's result on a placement whose lux-shim
// predates modes: it would run the sync as move.
const oldShim = "this Run's lux-shim predates sync modes; resume it to update"

// prepareSync fetches and bundles each ref, and returns what the shim is
// to do (nil: nothing), and a failed result for each repository that
// cannot be prepared: the caller reports those, and the Run goes on. Each
// bundle holds only the history after the checkout's known base
// (SyncBases, else GitBases); full: the whole history, the retry for a
// checkout that lacks its base.
func (p *placement) prepareSync(ctx context.Context, sp spec.RunSpec, refs []proto.SyncRef, requestID string, full bool) (*proto.SyncArgs, []proto.SyncResult) {
	return p.prepareSyncFrom(ctx, sp, refs, requestID, full, false)
}

// prepareResumeSync is prepareSync for a resume's sync, before the
// container exists: the restored checkouts are not changing, so on a host
// with no mirror of a repository its bundle borrows the checkout's
// objects instead of cloning one (gitws.SyncBundleFrom).
func (p *placement) prepareResumeSync(ctx context.Context, sp spec.RunSpec, refs []proto.SyncRef) (*proto.SyncArgs, []proto.SyncResult) {
	return p.prepareSyncFrom(ctx, sp, refs, "", false, true)
}

func (p *placement) prepareSyncFrom(ctx context.Context, sp spec.RunSpec, refs []proto.SyncRef, requestID string, full, fromCheckout bool) (*proto.SyncArgs, []proto.SyncResult) {
	if len(refs) == 0 {
		return nil, nil
	}
	rt, err := p.r.mountpoint(ctx, runtimeVolume(p.runID))
	sub := syncSubdir(requestID)
	if err == nil {
		dir := filepath.Join(rt, syncDir, sub)
		os.RemoveAll(dir)
		if err = os.MkdirAll(filepath.Dir(dir), 0o755); err == nil {
			err = os.Mkdir(dir, 0o755)
		}
	}
	bases := map[string]string{}
	shimModes := false
	p.mu.Lock()
	if p.state != nil {
		shimModes = p.state.ShimSyncModes
		if !full {
			maps.Copy(bases, p.state.GitBases)
			maps.Copy(bases, p.state.SyncBases)
		}
	}
	p.mu.Unlock()
	args := &proto.SyncArgs{}
	var failed []proto.SyncResult
	for _, ref := range refs {
		res := proto.SyncResult{Repo: ref.Repo, Ref: ref.Ref, Mode: proto.SyncModeOf(ref.Mode), Status: "failed"}
		var repo *spec.Repository
		if sp.Git != nil {
			for i := range sp.Git.Repositories {
				if sp.Git.Repositories[i].Name == ref.Repo {
					repo = &sp.Git.Repositories[i]
				}
			}
		}
		switch {
		case res.Mode != proto.SyncMove && !shimModes:
			res.Error = oldShim
		case err != nil:
			res.Error = "runtime volume: " + err.Error()
		case repo == nil:
			res.Error = "no repository " + ref.Repo + " in the spec"
		default:
			r := p.gitRepo(*repo)
			r.Ref = ref.Ref
			name := ref.Repo + ".bundle"
			checkout := ""
			if fromCheckout {
				// Resolved as a clone's is: never through a symlink out of
				// its volume. Unresolvable: through the mirror, as before.
				if _, dir, cerr := p.checkoutDir(repo.Path); cerr == nil {
					checkout = dir
				}
			}
			t, berr := p.r.git.SyncBundleFrom(ctx, r, bases[ref.Repo], checkout, filepath.Join(rt, syncDir, sub, name))
			if berr == nil {
				if t.Seeded {
					p.logf("sync bundled from the restored checkout, no mirror on this host", "repo", ref.Repo)
				}
				args.Repos = append(args.Repos, proto.SyncRepo{Name: ref.Repo, Path: repo.Path, Ref: ref.Ref, Mode: ref.Mode, Commit: t.Commit,
					Branch: t.Branch, Bundle: proto.ShimRunDir + "/" + syncDir + "/" + sub + "/" + name, Base: t.Base})
				continue
			}
			res.Error = scrubURL(berr, repo.URL)
		}
		failed = append(failed, res)
	}
	if len(args.Repos) == 0 {
		return nil, failed
	}
	return args, failed
}

// retryRefs are the refs of args to bundle again with the whole history:
// those of the named repositories, whose checkout lacked its bundle's base.
func retryRefs(args *proto.SyncArgs, names []string) []proto.SyncRef {
	var refs []proto.SyncRef
	for _, name := range names {
		for _, r := range args.Repos {
			if r.Name == name {
				refs = append(refs, proto.SyncRef{Repo: r.Name, Ref: r.Ref, Mode: r.Mode})
			}
		}
	}
	return refs
}

// syncSubdir is a sync's own directory of bundles: per request id (two
// syncs of a Run at once keep their bundles apart), "resume" for a
// resume's. The id is the caller's: hashed, never a path.
func syncSubdir(requestID string) string {
	if requestID == "" {
		return "resume"
	}
	h := sha256.Sum256([]byte(requestID))
	return "r-" + hex.EncodeToString(h[:8])
}

// removeSyncBundles deletes a sync's bundles once the shim has fetched
// them: the runtime volume keeps none.
func (p *placement) removeSyncBundles(ctx context.Context, requestID string) {
	if rt, err := p.r.mountpoint(ctx, runtimeVolume(p.runID)); err == nil {
		_ = os.RemoveAll(filepath.Join(rt, syncDir, syncSubdir(requestID)))
	}
}

// reportSync sends a repository's git.sync event, keeps a moved
// checkout's commit as the base of its live diffs, and any fetched one
// (a sync that did not fail) as its next bundle's prerequisite.
func (p *placement) reportSync(ctx context.Context, res proto.SyncResult, requestID string) {
	if res.Status != "failed" && res.To != "" {
		p.setBases(res.Repo, res.To, res.Moved())
	}
	var d map[string]any
	b, _ := json.Marshal(res)
	_ = json.Unmarshal(b, &d)
	if requestID != "" {
		d["requestId"] = requestID
	}
	_ = p.reportRetrying(ctx, proto.RunEvent{Type: proto.EvGitSync, Data: d})
}

// syncRunning is MsgSync: move a running placement's checkouts, then tell
// luxd (sync.done) whether any moved, so servers with afterSync restart.
func (p *placement) syncRunning(ctx context.Context, req proto.Sync) {
	p.mu.Lock()
	running := p.phase == "running"
	user := ""
	var sp spec.RunSpec
	if p.state != nil {
		user = p.state.User
		if p.state.Spec != nil {
			sp = *p.state.Spec
		}
	}
	p.mu.Unlock()
	done := map[string]any{"requestId": req.RequestID, "changed": false}
	// Reported with ctx, never a context cancelled meanwhile: a write
	// cancelled half-way closes the connection to luxd.
	defer func() { _ = p.reportRetrying(ctx, proto.RunEvent{Type: proto.EvSyncDone, Data: done}) }()
	if !running || user == "" {
		for _, r := range req.Repos {
			p.reportSync(ctx, proto.SyncResult{Repo: r.Repo, Ref: r.Ref, Mode: proto.SyncModeOf(r.Mode), Status: "failed", Error: "the Run is not running"}, req.RequestID)
		}
		return
	}
	defer p.removeSyncBundles(ctx, req.RequestID)
	args, failed := p.prepareSync(ctx, sp, req.Repos, req.RequestID, false)
	for _, res := range failed {
		p.reportSync(ctx, res, req.RequestID)
	}
	if args == nil {
		return
	}
	results := p.execSync(ctx, user, args)
	// A repository retried with the whole history is reported once: the
	// retry's outcome (moved, or why it failed) replaces its missingBase.
	if refs := retryRefs(args, proto.MissingBase(results)); len(refs) > 0 {
		retry, again := p.prepareSync(ctx, sp, refs, req.RequestID, true)
		if retry != nil {
			again = append(again, p.execSync(ctx, user, retry)...)
		}
		results = proto.MergeSyncRetry(results, again)
	}
	for _, res := range results {
		p.reportSync(ctx, res, req.RequestID)
		if res.Moved() {
			done["changed"] = true
		}
	}
}

// execSync runs `lux-shim sync` in the container as the workload user;
// when it cannot, every repository's result is failed.
func (p *placement) execSync(ctx context.Context, user string, args *proto.SyncArgs) (results []proto.SyncResult) {
	execCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	out, err := p.r.execShim(execCtx, p.runID, user, "sync", args)
	if err == nil {
		err = json.Unmarshal(out, &results)
	}
	if err != nil {
		return args.Failed(fmt.Sprintf("lux-shim sync: %v %s", err, strings.TrimSpace(string(out[:min(len(out), 300)]))))
	}
	return results
}

// onSyncFallback answers the shim's lux.sync.fallback before init: the
// named repositories bundled again with the whole history, sent as
// ShimSync (an empty one when none could be: the shim goes on).
func (p *placement) onSyncFallback(ctx context.Context, data json.RawMessage) {
	var d struct {
		Repos []string `json:"repos"`
	}
	_ = json.Unmarshal(data, &d)
	p.mu.Lock()
	first := p.sync
	var sp spec.RunSpec
	if p.state != nil && p.state.Spec != nil {
		sp = *p.state.Spec
	}
	p.mu.Unlock()
	var retry *proto.SyncArgs
	if first != nil {
		var failed []proto.SyncResult
		retry, failed = p.prepareSync(ctx, sp, retryRefs(first, d.Repos), "", true)
		// Reported with the shim's results (onSyncRecord), in place of
		// their missingBase.
		p.mu.Lock()
		p.syncRetryFailed = failed
		p.mu.Unlock()
	}
	if retry == nil {
		retry = &proto.SyncArgs{}
	}
	if err := p.sendShim(proto.ShimMsg{Type: proto.ShimSync, Sync: retry}); err != nil {
		p.logf("sync retry not sent", "err", err)
	}
}

// onSyncRecord reports the shim's sync before init (a lux.sync event in
// the output file) as git.sync events.
func (p *placement) onSyncRecord(ctx context.Context, data json.RawMessage) {
	var d struct {
		Results []proto.SyncResult `json:"results"`
	}
	if json.Unmarshal(data, &d) != nil {
		return
	}
	p.removeSyncBundles(ctx, "")
	p.mu.Lock()
	failed := p.syncRetryFailed
	p.syncRetryFailed = nil
	p.mu.Unlock()
	for _, res := range proto.MergeSyncRetry(d.Results, failed) {
		p.reportSync(ctx, res, "")
	}
}
