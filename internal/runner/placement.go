package runner

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/marcioapm/lux/internal/ids"
	"github.com/marcioapm/lux/internal/passwd"
	"github.com/marcioapm/lux/internal/podman"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/runner/disklimit"
	"github.com/marcioapm/lux/internal/spec"
)

// Labels on everything the runner creates, so it can find it again.
const (
	LabelManaged = "lux.managed"
	LabelRun     = "lux.run"
	LabelTenant  = "lux.tenant"
)

// placement is one stint of a Run on this host.
type placement struct {
	r        *Runner
	runID    string
	tenantID string
	epoch    int
	assign   *proto.Assign // nil when re-adopted after a runner restart
	// reclaimArmed: this process scheduled the spot reclamation's kill;
	// reclaimAt: its instant (unix ms, 0: none), kept here as well as in
	// state, which a placement has no copy of before restoreState.
	reclaimArmed bool
	reclaimAt    int64
	dir          string
	// prev is the Run's earlier placement on this host when this one was
	// assigned: this one touches nothing of the Run's until prev is done.
	// Set before run starts; cleared under mu once prev is done, because a
	// later placement's waitPrevious reads it under mu.
	prev *placement
	// nudge wakes waitPrevious to re-check a stop or a fence.
	nudge chan struct{}
	// startingDue asks reportStarting for a report (progress);
	// stopStarting ends it and startingDone closes once it has returned.
	// Made by run; nil for a placement adopted after a restart.
	startingDue  chan struct{}
	stopStarting context.CancelFunc
	startingDone chan struct{}

	mu      sync.Mutex
	state   *runState
	phase   string // assigned | starting | running | stopping | exited | done
	stale   bool
	stopWhy string
	// cancelStart ends the steps before the container starts (an image
	// build, a pull, a clone) when the placement is stopped meanwhile.
	cancelStart context.CancelFunc
	// cancelExport ends finish's volume exports; nil outside them.
	cancelExport context.CancelFunc
	shimConn     net.Conn
	shimEnc      *json.Encoder
	done         chan struct{}
	session      string // latest session id the adapter reported
	sessionLost  bool   // the adapter could not resume the assigned one
	// liveIdle and liveBusy carry the agent's activity to the live
	// snapshot loop (livesnapshot.go); cancelLive ends the loop's work
	// when a stop is requested. Set by supervise.
	liveIdle, liveBusy chan struct{}
	cancelLive         context.CancelFunc
	// execMu: held for writing while a live snapshot has the container
	// paused, for reading by each podman exec into it (which fails on a
	// paused container) and each write to its shim (sendShim), so none
	// waits on a frozen workload. frozen: every unpause after one failed,
	// or a restart found it paused and could not resume it.
	execMu sync.RWMutex
	frozen atomic.Bool
	// shimMu serializes writes to the shim, so that p.mu is never held
	// while one waits on the workload.
	shimMu sync.Mutex
	user   passwd.User // who the workload runs as
	// groups are the workload's supplementary gids from the image's
	// /etc/group (imageGroups), recomputed on every placement.
	groups []int
	// env is what the runner places things by in the workload's
	// environment (workloadEnv: HOME, XDG_DATA_HOME); made are the
	// directories the engine stores' mounts make, for the shim to hand over.
	env      map[string]string
	made     []string
	peakDisk int64
	disk     disklimit.Watch
	// lastDisk: used bytes at the latest conclusive disk sample, for the
	// low-free-space guard, 0 after an inconclusive one (unknown is never
	// over); lastRw: the writable layer's share of it at its latest
	// successful probe, what a stop frees at once. pressureStop: the guard
	// asked luxd to stop it.
	lastDisk int64
	lastRw   int64
	// lastState: the state volumes' share of lastDisk, what a live
	// snapshot exports (0: not known).
	lastState    int64
	pressureStop bool
	// diskProbeFailed: a running sample's disk probe failed, logged once.
	diskProbeFailed bool
	netRx           int64
	netTx           int64
	netClasses      netBaseline
	cgroup          string
	cpuPeak         cpuPeak
	// imagePlatforms: what the image's reference offers (learnPlatforms);
	// nil when unknown.
	imagePlatforms []string
	ip             string // the container's address, once looked up
	// exited: per server, the gen the shim reported exited.
	exited map[string]int64
	// srvSet: the servers luxd last sent (servers.go).
	srvSet *proto.Servers
	// diffing: a live diff is under way (diff.go).
	diffing bool
	// sync: the checkouts the shim moves before init (sync.go);
	// syncRetryFailed: those its whole-history retry could not bundle.
	sync            *proto.SyncArgs
	syncRetryFailed []proto.SyncResult
	// gitCreds: per repository name, the latest credential a push or sync
	// carried; it replaces assign.Secrets[credential] (gitRepo). Memory only.
	gitCreds map[string]string
	// memoryLimit: the container's memory limit, once this placement
	// started it (0 when re-adopted).
	memoryLimit int64
	// oomKills: the highest memory.oom_kill count seen in the output file
	// (onOOMKill); starts at what state.json says luxd already has.
	oomKills int64
	// oomPending: counts seen and not yet delivered, in order;
	// oomSending: deliverOOMKills is running.
	oomPending []oomKill
	oomSending bool
	// published: the artifact ids of lux.artifact records seen, toward
	// maxPublished. Only the one goroutine handling them uses it.
	published map[string]bool
	// registry keeps the registry proxy's scope; nil without the proxy, or
	// while the shim cannot take one.
	registry *scopeKeeper
}

func newPlacement(r *Runner, a proto.Assign, prev *placement) *placement {
	return &placement{
		r: r, runID: a.RunID, tenantID: a.TenantID, epoch: a.Epoch, assign: &a,
		dir: r.runDir(a.RunID), phase: "assigned", prev: prev,
		done: make(chan struct{}), nudge: make(chan struct{}, 1),
	}
}

func containerName(runID string) string    { return "lux-" + runID }
func volumeName(runID, name string) string { return "lux-" + runID + "-" + name }
func runtimeVolume(runID string) string    { return "lux-" + runID + "--rt" }
func networkName(runID string) string      { return "lux-" + runID }

// container is the id of the container this placement created; "" before
// its create succeeded. Every podman call about this placement's own
// container goes by it: another epoch of the Run may hold the Run's name.
func (p *placement) container() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == nil {
		return ""
	}
	return p.state.Container
}

func (p *placement) runningStatus() proto.Status {
	p.mu.Lock()
	limit := p.memoryLimit
	p.mu.Unlock()
	return proto.Status{State: "running", Times: p.times(), MemoryLimit: limit, ImagePlatforms: p.platforms()}
}

// liveState is the state reported in heartbeats; "" when not live. An
// exited placement is still live until finish has reported it: luxd counts
// it live until then, and reaps its lease if the snapshot outlasts it.
func (p *placement) liveState() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stale {
		return ""
	}
	switch p.phase {
	case "assigned", "starting":
		return "starting"
	case "running", "stopping":
		return p.phase
	case "exited":
		return "stopping"
	}
	return ""
}

// finishing: the workload has ended and the placement is snapshotting or
// reporting it.
func (p *placement) finishing() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.phase == "exited"
}

// markStale fences the placement off: it reports nothing more, and writes
// nothing more under p.dir, which the Run's next placement here owns. The
// fence itself is recorded once, before that placement starts.
func (p *placement) markStale() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stale {
		return
	}
	if p.state != nil {
		p.state.Stale = true
		_ = p.saveStateLocked()
	}
	p.stale = true
	p.wake()
	// One still starting stops: it would make a container for nothing.
	if p.cancelStart != nil {
		p.cancelStart()
	}
}

// saveStateLocked persists the run state, unless the placement is fenced
// off: then the Run's next placement here owns p.dir. p.mu must be held.
func (p *placement) saveStateLocked() error {
	if p.stale || p.state == nil {
		return nil
	}
	p.r.diskChanged()
	return writeRunState(p.dir, p.state)
}

func (p *placement) saveState() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.saveStateLocked()
}

func (p *placement) isStale() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stale
}

// abandonSnapshot cancels finish's volume exports if they are under way.
// Past them the snapshot is completed and reported as usual.
func (p *placement) abandonSnapshot() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cancelExport != nil {
		p.cancelExport()
	}
}

func (p *placement) setPhase(ph string) {
	p.mu.Lock()
	p.phase = ph
	p.mu.Unlock()
	p.r.diskChanged()
}

// removeTimeout bounds finish's removal of its container.
const removeTimeout = time.Minute

// handoverWait bounds how long a placement waits for the Run's previous
// placement on this host to end. That one is killed, abandoning its volume
// exports (and finish's last sampleSlow, whose walk stops at the cancel),
// or past them: its reports outlast a host lease only while the host is
// cut off from luxd, and its container's removal takes at most
// removeTimeout plus podman's WaitDelay.
func (r *Runner) handoverWait() time.Duration {
	if r.handover > 0 {
		return r.handover
	}
	lease := time.Duration(r.lease.Load())
	if lease <= 0 {
		lease = 30 * time.Second
	}
	return lease + removeTimeout + podman.WaitDelay
}

func (p *placement) logf(msg string, args ...any) {
	p.r.log.Info(msg, append([]any{"run", p.runID, "epoch", p.epoch}, args...)...)
}

func (p *placement) mark(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state.Times == nil {
		p.state.Times = map[string]int64{}
	}
	if _, ok := p.state.Times[key]; !ok {
		p.state.Times[key] = time.Now().UnixMilli()
	}
	_ = p.saveStateLocked()
}

// progress marks a start phase ("" for none) and asks reportStarting to
// tell luxd, without waiting for it.
func (p *placement) progress(key string) {
	if key != "" {
		p.mark(key)
	}
	select {
	case p.startingDue <- struct{}{}:
	default: // a report is already due; it carries this mark too
	}
}

// reportStarting sends a starting status each time progress asks, until
// ctx ends (endStartingReports). One goroutine sends them, so they reach
// luxd in order; each carries every mark so far, so asks made while one is
// sent fold into the next, and a report luxd misses loses no mark.
func (p *placement) reportStarting(ctx context.Context) {
	defer close(p.startingDone)
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.startingDue:
		}
		_ = p.report(ctx, proto.MsgStatus, proto.Status{State: "starting", Times: p.times(), ImagePlatforms: p.platforms()})
	}
}

// endStartingReports stops reportStarting, abandoning a report in flight,
// and waits for it to return: called before the placement's running or end
// report, so no starting report is sent or retried after either.
func (p *placement) endStartingReports() {
	if p.stopStarting == nil {
		return
	}
	p.stopStarting()
	<-p.startingDone
}

func (p *placement) times() map[string]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	t := map[string]int64{}
	if p.state == nil {
		return t
	}
	for k, v := range p.state.Times {
		t[k] = v
	}
	return t
}

// report sends a report about this placement; a stale nack fences it off.
func (p *placement) report(ctx context.Context, typ string, data any) error {
	_, err := p.reportAck(ctx, typ, data)
	return err
}

func (p *placement) reportAck(ctx context.Context, typ string, data any) (proto.Ack, error) {
	if p.isStale() {
		return proto.Ack{}, errStale
	}
	ack, err := p.r.conn.ReportAck(ctx, proto.Frame{Type: typ, RunID: p.runID, Epoch: p.epoch, Data: proto.Marshal(data)})
	if errors.Is(err, errStale) {
		p.logf("luxd fenced this placement off; stopping it")
		p.markStale()
		go p.kill(context.WithoutCancel(ctx))
	}
	return ack, err
}

// reportRetrying reports an event that must reach luxd (it records state
// the Run depends on), retrying until it does, the placement is fenced off,
// or ctx ends.
func (p *placement) reportRetrying(ctx context.Context, ev proto.RunEvent) error {
	for {
		err := p.report(ctx, proto.MsgRunEvent, ev)
		if err == nil || errors.Is(err, errStale) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func (p *placement) event(ctx context.Context, typ string, data map[string]any) {
	go func() {
		c, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		_ = p.report(c, proto.MsgRunEvent, proto.RunEvent{Type: typ, Data: data})
	}()
}

// restoreState starts the placement's run state from its assignment: what
// it carries over from an earlier placement, and state.json's volumes.
func (p *placement) restoreState() {
	a := p.assign
	prev, _ := readRunState(p.dir)
	st := &runState{RunID: p.runID, TenantID: p.tenantID, Epoch: p.epoch, Phase: "assigned", Times: map[string]int64{}}
	stored, _, _ := a.Spec.SplitSecrets()
	st.Spec = &stored
	st.LiveSnapshotSec = a.LiveSnapshotSec
	if prev != nil {
		st.VolumesSnapshot, st.VolumesEpoch = prev.VolumesSnapshot, prev.VolumesEpoch
	}
	// Clone commits of what an earlier placement cloned; a clone here
	// replaces its repository's.
	st.GitBases = maps.Clone(a.GitBases)
	st.SyncBases = maps.Clone(a.SyncBases)
	// The container starts with this runner's --shim mounted.
	st.ShimSyncModes = p.r.shimSyncModes
	if a.Registry != nil {
		if p.r.shimRegistry {
			st.Registry = a.Registry
		} else {
			p.r.log.Warn("this runner's --shim lacks "+proto.ShimCapRegistry+": the Run gets no registry proxy", "run", p.runID, "epoch", p.epoch)
		}
	}
	p.mu.Lock()
	// A reclamation received while waiting for the previous placement.
	st.ReclaimKillAt = p.reclaimAt
	p.state = st
	p.mu.Unlock()
	_ = p.saveState()
}

// waitPrevious waits, up to handoverWait, for the Run's previous placement
// on this host to end (its snapshot reported, or its fenced teardown done):
// until then its container, volumes and run state are its own. A stop or
// a fence of this placement ends the wait.
func (p *placement) waitPrevious() error {
	wait := p.r.handoverWait()
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	// prev may itself have been waiting for an older one: wait down the
	// chain. A placement drops its prev only once that one is done.
	for prev := p.prev; prev != nil; {
		select {
		case <-prev.done:
			prev.mu.Lock()
			next := prev.prev
			prev.mu.Unlock()
			prev = next
		case <-p.nudge:
			if p.pendingStop() != "" {
				return errStoppedBeforeStart
			}
			if p.isStale() {
				return errStale
			}
		case <-deadline.C:
			p.logf("the previous placement here did not end in time", "previous", prev.epoch, "waited", wait)
			return fmt.Errorf("the Run's epoch %d on this host did not end within %s", prev.epoch, wait)
		}
	}
	p.mu.Lock()
	p.prev = nil
	p.mu.Unlock()
	return nil
}

func (p *placement) wake() {
	select {
	case p.nudge <- struct{}{}:
	default:
	}
}

var errStoppedBeforeStart = errors.New("stopped before start")

// startEnd is the exit code and reason of a placement that ended without
// running its workload, in state "failed" or "exited" (stopped).
func startEnd(state string) (int, string) {
	if state == "exited" {
		return 0, "stopped"
	}
	return 125, "start-failed"
}

// reportStartEnd reports the end of a placement that never ran its
// workload, until luxd has it or the placement is fenced off.
func (p *placement) reportStartEnd(ctx context.Context, state, msg string) {
	p.setPhase("exited")
	code, reason := startEnd(state)
	for p.report(ctx, proto.MsgStatus, proto.Status{State: state, ExitCode: &code, Reason: reason, Message: msg, Times: p.times(), ImagePlatforms: p.platforms()}) != nil {
		if p.isStale() || ctx.Err() != nil {
			return
		}
		time.Sleep(time.Second)
	}
	p.setPhase("done")
}

// failBeforeStart ends a placement that never took over the Run on this
// host: its run state and everything else under p.dir stay the previous
// placement's, so nothing is written there.
func (p *placement) failBeforeStart(ctx context.Context, err error) {
	msg := "handover: " + err.Error()
	switch {
	case errors.Is(err, errStale):
		p.setPhase("done")
	case errors.Is(err, errStoppedBeforeStart):
		p.reportStartEnd(ctx, "exited", msg)
	default:
		p.reportStartEnd(ctx, "failed", msg)
	}
}

// run takes a placement from assignment to its final report.
func (p *placement) run(ctx context.Context) {
	defer close(p.done)
	a := p.assign
	sp := a.Spec
	// The prompt's images go to this placement's shim config and nowhere
	// else: not runner memory past it, not state.json.
	prompt := a.PromptAttachments
	a.PromptAttachments = nil
	if err := p.waitPrevious(); err != nil {
		p.failBeforeStart(ctx, err)
		return
	}
	p.restoreState()
	p.setPhase("starting")
	startingCtx, stopStarting := context.WithCancel(ctx)
	p.startingDue, p.stopStarting, p.startingDone = make(chan struct{}, 1), stopStarting, make(chan struct{})
	go p.reportStarting(startingCtx)
	defer p.endStartingReports()
	p.progress("")

	// Until the container starts, a stop cancels whatever is under way.
	startCtx, cancelStart := context.WithCancel(ctx)
	defer cancelStart()
	p.mu.Lock()
	p.cancelStart = cancelStart
	stopped := p.stopWhy != ""
	p.mu.Unlock()
	if stopped {
		cancelStart()
	}
	fail := func(stage string, err error) {
		p.endStartingReports()
		// Nothing runs on the Run's network without a container.
		p.removeNetwork()
		if p.pendingStop() != "" {
			p.finishWithoutContainer(ctx, "exited", "stopped before start")
			return
		}
		p.logf("placement failed", "stage", stage, "err", err)
		p.finishWithoutContainer(ctx, "failed", fmt.Sprintf("%s: %v", stage, err))
	}

	if sp.Sandbox.NestedContainers && p.r.nestedSeccomp == "" {
		fail("sandbox", errors.New("this host does not offer nested containers (lux-runner --nested)"))
		return
	}
	// The network and its egress rules first: an image build runs on it,
	// and the container joins it; both need its rules.
	network, err := p.setupNetwork(startCtx, sp)
	if err != nil {
		fail("network", err)
		return
	}
	image, err := p.ensureImage(startCtx, sp, network)
	// Pinned until its container exists (then podman itself refuses to
	// remove it): the GC must not take it while volumes and repositories
	// are being prepared.
	unpin := p.r.images.pin(image)
	defer unpin() // on any early return; idempotent
	if err != nil {
		fail("image", err)
		return
	}
	p.mu.Lock()
	p.state.Image = image
	p.mu.Unlock()
	info, err := p.r.pm.ImageInspect(startCtx, image)
	if err == nil {
		p.learnPlatforms(startCtx, image, sp.Image.Build != nil, info)
	}
	p.progress("imageReady")
	if err != nil {
		fail("image", err)
		return
	}
	imageRoot, closeImage, err := p.openImage(startCtx, image)
	if err != nil {
		fail("image", err)
		return
	}
	defer closeImage() // on any early return
	var warn string
	if p.user, p.groups, warn, err = workloadUser(sp, info, imageRoot); err != nil {
		fail("user", err)
		return
	}
	if warn != "" {
		p.event(ctx, proto.EvWarning, map[string]any{"message": warn})
	}
	p.mu.Lock()
	p.state.User = fmt.Sprintf("%d:%d", p.user.UID, p.user.GID)
	p.mu.Unlock()
	if sp.Sandbox.NestedContainers {
		p.env = workloadEnv(sp, info)
	}
	if err := p.stopPrevious(startCtx); err != nil {
		fail("volumes", err)
		return
	}
	defer p.holdCaches(sp)()
	if err := p.prepareVolumes(startCtx, sp, a.Resume); err != nil {
		fail("volumes", err)
		return
	}
	if p.made, err = madeParents(p.state.EngineVolumes, p.state.Volumes, nestedHome(p.user, p.env), imageRoot,
		func(v volumeRef) (string, error) { return p.r.mountpoint(startCtx, v.Volume) }); err != nil {
		fail("volumes", err)
		return
	}
	closeImage()
	p.progress("volumesRestored")
	if err := p.materializeRepos(startCtx, sp, p.user); err != nil {
		fail("git", err)
		return
	}
	// A resume's sync: fetched now, applied by the shim before init.
	var syncFailed []proto.SyncResult
	p.sync, syncFailed = p.prepareResumeSync(startCtx, sp, a.Sync)
	for _, res := range syncFailed {
		p.reportSync(startCtx, res, "")
	}
	// Clones and a sync's fetches are done (at once without repositories).
	p.progress("reposReady")

	if p.pendingStop() != "" {
		fail("stop", nil)
		return
	}

	err = p.createContainer(ctx, sp, image, network, prompt)
	unpin()
	if err != nil {
		fail("container", err)
		return
	}
	ctr := p.container()
	if err := p.r.pm.Start(ctx, ctr); err != nil {
		fail("start", err)
		return
	}
	// Fenced while it was being made: a kill then may have found it
	// created but not yet running.
	if p.isStale() {
		p.kill(ctx)
	}
	p.progress("containerStarted")
	p.mu.Lock()
	p.state.Phase = "started"
	p.mu.Unlock()
	_ = p.saveState()
	p.mu.Lock()
	p.memoryLimit = p.r.mem.limit(int64(sp.Resources.Memory))
	p.mu.Unlock()
	if st, err := p.r.pm.Inspect(ctx, ctr); err == nil {
		p.mu.Lock()
		p.cgroup = st.CgroupPath
		p.mu.Unlock()
	}

	// A spot reclamation received while starting: the workload is never
	// started (no ShimStart); the shim is told to stop with the first
	// notice's deadline, or, past it, the container is killed outright.
	reclaiming := p.pendingStop() == stopSpotReclaim
	var shimErr error
	switch {
	case reclaiming && p.reclaimPastDeadline():
		_ = p.r.pm.Kill(ctx, ctr, "KILL")
	case reclaiming:
		shimErr = p.dialShim(ctx)
	default:
		shimErr = p.startShim(ctx, a)
	}
	// Whatever the starting reports have not delivered rides on the
	// running report or the end report: both carry every mark.
	p.endStartingReports()
	if shimErr != nil {
		p.logf("shim start failed", "err", shimErr)
		_ = p.r.pm.Kill(ctx, ctr, "KILL")
	} else if reclaiming {
		p.setPhase("stopping")
		go p.report(ctx, proto.MsgStatus, proto.Status{State: "stopping"})
	} else {
		p.setPhase("running")
		go p.report(ctx, proto.MsgStatus, p.runningStatus())
		p.askRegistryScope(proto.AskStart)
	}
	// A stop that arrived while starting. A reclamation always goes with
	// its deadline: never the ordinary stop's hook and grace.
	switch why := p.pendingStop(); {
	case why == stopSpotReclaim:
		p.reclaim(ctx)
	case why != "":
		p.sendStop(ctx, why)
	}
	p.supervise(ctx)
}

// supervise follows a started container to its end: tails its output for
// adapter events, waits for it to exit, then snapshots and reports.
func (p *placement) supervise(ctx context.Context) {
	// Live snapshots while the container runs, ended by its exit or a
	// stop: the exit snapshot follows. Its channels are made before the
	// tailer, which feeds them, starts.
	liveCtx, stopLive := context.WithCancel(ctx)
	defer stopLive()
	p.mu.Lock()
	p.liveIdle, p.liveBusy = make(chan struct{}, 1), make(chan struct{}, 1)
	p.cancelLive = stopLive
	stopping := p.stopWhy != ""
	p.mu.Unlock()
	if stopping {
		stopLive()
	}
	exited := make(chan struct{})
	tailDone := make(chan struct{})
	go func() { defer close(tailDone); p.tailEvents(ctx, exited) }()
	checkCtx, stopChecks := context.WithCancel(ctx)
	defer stopChecks()
	go p.checkServers(checkCtx)
	liveDone := make(chan struct{})
	go func() { defer close(liveDone); p.liveSnapshots(liveCtx) }()
	scopeCtx, stopScope := context.WithCancel(ctx)
	defer stopScope()
	go p.keepRegistryScope(scopeCtx)

	ctr := p.container()
	code, err := p.r.pm.Wait(ctx, ctr)
	if err != nil {
		p.logf("podman wait failed", "err", err)
	}
	stopLive()
	p.mark("exited")
	stopScope()
	// Nothing on the Run's network any more: its rules and stub go (its
	// bridge, until removed, falls to the fail-closed drop).
	p.removeNetwork()
	p.closeShim()
	// Nothing writes the output file after the container exits: the tailer
	// reads to its end and returns, so no final event is missed.
	close(exited)
	<-tailDone
	<-liveDone

	exit := p.readExit(code)
	if st, err := p.r.pm.Inspect(ctx, ctr); err == nil && ranOutOfMemory(exit, st.OOMKilled) {
		exit.Reason, exit.Message = "oom", "killed: out of memory"
	}
	p.finish(ctx, exit)
}

func (p *placement) readExit(code int) *exitRecord {
	rt, _ := p.r.mountpoint(context.Background(), runtimeVolume(p.runID))
	var b []byte
	f, err := openRegular(filepath.Join(rt, proto.ExitFile(p.epoch)))
	if err == nil {
		b, err = io.ReadAll(f)
		f.Close()
	}
	return exitFrom(code, b, err)
}

// exitFrom is the exit record of a container that exited with code, from
// its shim's exit file (b, or the error reading it).
func exitFrom(code int, b []byte, err error) *exitRecord {
	e := &exitRecord{Code: code, Reason: "exited"}
	if err != nil {
		e.Reason, e.Message = "crashed", "the container exited without the shim recording why"
		e.Failed = true
		return e
	}
	var info proto.ExitInfo
	if json.Unmarshal(b, &info) == nil {
		e.Code, e.Reason, e.Message, e.OutputSeq = info.ExitCode, info.Reason, info.Message, info.LastSeq
		e.signal, e.memoryOOM, e.shimReported = info.Signal, info.MemoryOOM, true
		if info.Reason == "start-failed" {
			e.Failed = true
		}
	}
	return e
}

// Podman's OOMKilled includes nested containers. Prefer the shim's local
// Run-limit pressure count plus an exited workload's SIGKILL/137; without
// that count, retain Podman's fallback. Cumulative pressure cannot tie a
// specific kill to the limit (docs/podman.md#out-of-memory).
func ranOutOfMemory(e *exitRecord, podmanOOMKilled bool) bool {
	if !e.shimReported || e.memoryOOM == nil {
		return podmanOOMKilled
	}
	killed := e.signal == syscall.SIGKILL.String() || e.Code == 128+int(syscall.SIGKILL)
	return e.Reason == "exited" && *e.memoryOOM > 0 && killed
}

// finish snapshots the state volumes and reports: snapshot first, so that
// by the time luxd sees the Run stopped its snapshot is recorded.
func (p *placement) finish(ctx context.Context, exit *exitRecord) {
	exportCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	p.mu.Lock()
	p.phase = "exited"
	p.cancelExport = cancel
	p.state.Exit = exit
	p.state.Phase = "exited"
	p.state.LastExitAt = time.Now().UnixMilli()
	// Re-adopted after its snapshot was reported: only its disk release
	// and its end remain.
	snapshotReported := p.state.ReleasePending
	p.mu.Unlock()
	_ = p.saveState()
	p.sampleSlow(exportCtx)
	usage := p.usage()

	if p.isStale() {
		p.logf("placement ended (stale; not reported)")
		p.setPhase("done")
		return
	}
	if !snapshotReported {
		// Live snapshots still on the host go: the exit snapshot that
		// follows is the newer state, and luxd makes none of them the
		// Run's once its placement stops, so their uploads would only
		// hold up the exit snapshot's.
		p.dropLive()
		p.collectCheckpoints(ctx)
	}
	if !snapshotReported && !p.reportSnapshot(ctx, exportCtx, exit) {
		return
	}
	// A spot Run's disk is free for luxd at its end report: its container
	// and volumes go first. Its output and artifacts are blobs, staged above.
	if p.spot() && !p.releaseDisk(ctx) {
		return
	}

	st := proto.Status{State: "exited", ExitCode: &exit.Code, Reason: exit.Reason, Message: exit.Message,
		OutputSeq: exit.OutputSeq, Times: p.times(), Usage: usage, ImagePlatforms: p.platforms()}
	if exit.Failed {
		st.State = "failed"
	}
	for p.report(ctx, proto.MsgStatus, st) != nil {
		if p.isStale() || ctx.Err() != nil {
			return
		}
		time.Sleep(time.Second)
	}
	// Remove by ID after the final ack: a concurrent resume may already
	// have created another container under the Run's name. Keep the volumes.
	p.mu.Lock()
	id, image := p.state.Container, p.state.Image
	p.mu.Unlock()
	if id != "" {
		// A hung podman must not keep the placement in "exited" indefinitely.
		rmCtx, cancel := context.WithTimeout(ctx, removeTimeout)
		if err := p.r.pm.Remove(rmCtx, id); err != nil {
			p.r.log.Warn("removing the stopped container failed", "run", p.runID, "epoch", p.epoch, "container", id, "err", err)
		}
		cancel()
	}
	if image != "" {
		// Start the image TTL at the stop without claiming an operator's image.
		p.r.images.touch(image, p.tenantID)
	}
	p.mu.Lock()
	p.state.Phase = "reported"
	p.mu.Unlock()
	_ = p.saveState()
	p.setPhase("done")
	p.logf("placement ended", "exit", exit.Code, "reason", exit.Reason)
}

// reportSnapshot exports and reports the exit snapshot; false when finish
// must stop here (the export was abandoned, or the placement fenced off or
// the runner stopping before luxd had it).
func (p *placement) reportSnapshot(ctx, exportCtx context.Context, exit *exitRecord) bool {
	sd, err := p.snapshot(ctx, exportCtx)
	p.mu.Lock()
	p.cancelExport = nil
	p.mu.Unlock()
	if err != nil && exportCtx.Err() != nil {
		p.logf("snapshot abandoned: the Run's next epoch was assigned here", "err", err)
		p.setPhase("done")
		return false
	}
	if err != nil {
		p.logf("snapshot failed", "err", err)
		sd = &proto.SnapshotDone{Error: err.Error(), OutputSeq: exit.OutputSeq}
	}
	var ack proto.Ack
	for {
		if ack, err = p.reportAck(ctx, proto.MsgSnapshotDone, sd); err == nil {
			break
		}
		if p.isStale() || ctx.Err() != nil {
			return false
		}
		time.Sleep(time.Second)
	}
	// luxd has the snapshot (or refused it): its blobs can be uploaded (or
	// deleted).
	if sd.Manifest.SnapshotID != "" {
		p.r.snapshotAcked(sd.Manifest.SnapshotID, ack)
	}
	p.r.uploads.kick()
	return true
}

func (p *placement) spot() bool { return p.assign != nil && p.assign.Spec.Spot }

// releaseRetry is how long releaseDisk waits between attempts. A variable
// for tests only.
var releaseRetry = 5 * time.Second

// releaseDisk removes a spot placement's container and its state,
// ephemeral and engine volumes (never resumed: nothing to keep), retrying
// until it has. Until then the end is not reported, so luxd keeps the
// placement live and its disk reserved; ReleasePending, persisted first,
// brings a restarted runner back here. The runtime volume (the output
// file, until its blob is uploaded) stays for the host TTL, as for any
// Run. false: fenced off or the runner stopping.
func (p *placement) releaseDisk(ctx context.Context) bool {
	p.mu.Lock()
	p.state.ReleasePending = true
	id := p.state.Container
	vols := append(slices.Clone(p.state.Volumes), p.state.EngineVolumes...)
	p.mu.Unlock()
	_ = p.saveState()
	for reported := false; ; {
		err := p.removeWorkloadDisk(ctx, id, vols)
		if err == nil {
			return true
		}
		p.r.log.Warn("releasing a spot Run's disk failed; its end is not reported yet", "run", p.runID, "epoch", p.epoch, "err", err)
		if !reported {
			// Once, so luxd shows why the Run stays stopping.
			reported = true
			p.event(ctx, proto.EvDiskReleaseFailed, map[string]any{"error": err.Error()})
		}
		if p.isStale() || ctx.Err() != nil {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(releaseRetry):
		}
	}
}

func (p *placement) removeWorkloadDisk(ctx context.Context, id string, vols []volumeRef) error {
	rmCtx, cancel := context.WithTimeout(ctx, removeTimeout)
	defer cancel()
	if id != "" {
		if err := p.r.pm.Remove(rmCtx, id); err != nil {
			return err
		}
	}
	for _, v := range vols {
		if v.Kind == "cache" {
			continue
		}
		if err := p.r.pm.VolumeRemove(rmCtx, v.Volume); err != nil {
			return err
		}
		p.r.forgetMountpoint(v.Volume)
	}
	return nil
}

// finishWithoutContainer ends a placement that never started a workload.
// Its state volumes are unchanged, so the snapshot is the one it started
// from. A spot placement's end frees its disk at luxd: the volumes made so
// far and a container created but not started go first. ReleasePending is
// saved with the exited phase, so a re-adopting finish takes no snapshot.
func (p *placement) finishWithoutContainer(ctx context.Context, state, msg string) {
	code, reason := startEnd(state)
	p.mu.Lock()
	p.state.Exit = &exitRecord{Code: code, Reason: reason, Message: msg, Failed: state == "failed"}
	p.state.Phase = "exited"
	p.state.ReleasePending = p.spot()
	p.mu.Unlock()
	_ = p.saveState()
	if p.spot() && !p.releaseDisk(ctx) {
		return
	}
	p.reportStartEnd(ctx, state, msg)
}

// ---- volumes ----------------------------------------------------------------

// stopPrevious stops an earlier placement's container if it still runs, so
// nothing writes to the volumes while they are emptied or restored. A
// container that cannot be stopped fails the placement.
func (p *placement) stopPrevious(ctx context.Context) error {
	name := containerName(p.runID)
	st, err := p.r.pm.Inspect(ctx, name)
	// A paused one (a live export's, never resumed) is not running, and
	// would write once resumed: killed too.
	if err != nil || !st.Running && st.Status != "paused" {
		return err
	}
	if err := p.r.pm.Kill(ctx, name, "KILL"); err != nil {
		return fmt.Errorf("stop previous container: %w", err)
	}
	if _, err := p.r.pm.Wait(ctx, name); err != nil {
		return fmt.Errorf("wait for previous container: %w", err)
	}
	return nil
}

func (p *placement) prepareVolumes(ctx context.Context, sp spec.RunSpec, resume *proto.ResumeInfo) error {
	labels := map[string]string{LabelManaged: "true", LabelRun: p.runID, LabelTenant: p.tenantID}
	var refs []volumeRef
	for _, v := range sp.Volumes {
		name := volumeName(p.runID, v.Name)
		if v.Kind == "cache" {
			name = p.cacheVolume(v.Name)
		}
		refs = append(refs, volumeRef{Name: v.Name, Volume: name, Path: v.Path, Kind: v.Kind})
	}
	// Under p.mu: a stop arriving now saves p.state while the volumes are made.
	p.mu.Lock()
	p.state.Volumes = refs
	p.state.EngineVolumes = nestedVolumes(p.runID, sp, p.user, p.env)
	p.mu.Unlock()

	// The runtime volume holds the shim's socket, config and output files.
	// A named volume, because an idmapped mount needs a filesystem that
	// supports it, and the socket must be reachable from both sides.
	if !p.r.pm.VolumeExists(ctx, runtimeVolume(p.runID)) {
		if err := p.r.pm.VolumeCreate(ctx, runtimeVolume(p.runID), labels); err != nil {
			return err
		}
	}

	var manifest *proto.Manifest
	if resume != nil {
		manifest = resume.Snapshot
	}
	local := manifest != nil && p.state.VolumesSnapshot == manifest.SnapshotID
	if local {
		for _, v := range refs {
			if v.Kind == "state" && !p.r.pm.VolumeExists(ctx, v.Volume) {
				local = false
			}
		}
	}
	if local {
		p.event(ctx, "volumes.local", map[string]any{"snapshotId": manifest.SnapshotID})
	}

	for _, v := range append(slices.Clone(refs), p.state.EngineVolumes...) {
		switch {
		case v.Kind == "cache":
			if err := p.prepareCache(ctx, v); err != nil {
				return err
			}
		case v.Kind == "ephemeral":
			// Empty on every placement, as a new host's.
			_ = p.r.pm.VolumeRemove(ctx, v.Volume)
			p.r.forgetMountpoint(v.Volume)
			if err := p.r.pm.VolumeCreate(ctx, v.Volume, labels); err != nil {
				return err
			}
		case local:
			// Same host, same snapshot: nothing moves.
		default:
			_ = p.r.pm.VolumeRemove(ctx, v.Volume)
			p.r.forgetMountpoint(v.Volume)
			if err := p.r.pm.VolumeCreate(ctx, v.Volume, labels); err != nil {
				return err
			}
			if manifest == nil {
				continue
			}
			var snap *proto.VolumeSnapshot
			for i := range manifest.Volumes {
				if manifest.Volumes[i].Name == v.Name {
					snap = &manifest.Volumes[i]
				}
			}
			if snap == nil {
				continue // a volume added since: starts empty
			}
			if err := p.restoreVolume(ctx, v.Volume, snap); err != nil {
				return fmt.Errorf("restore %s: %w", v.Name, err)
			}
		}
	}
	if manifest != nil && !local {
		p.event(ctx, "volumes.restored", map[string]any{"snapshotId": manifest.SnapshotID, "from": "s3"})
	}
	p.mu.Lock()
	if manifest != nil {
		p.state.VolumesSnapshot, p.state.VolumesEpoch = manifest.SnapshotID, manifest.Epoch
	}
	// From here the volumes are this placement's and will diverge from
	// the snapshot.
	p.state.VolumesSnapshot = ""
	p.mu.Unlock()
	return p.saveState()
}

// restoreVolume imports one volume from a local snapshot file if this host
// still has it, else downloads it through luxd.
func (p *placement) restoreVolume(ctx context.Context, volume string, snap *proto.VolumeSnapshot) error {
	var src io.ReadCloser
	localPath := p.r.blobPath(snap.BlobID)
	if f, err := os.Open(localPath); err == nil {
		src = f
	} else {
		body, err := p.r.api.download(ctx, snap.BlobID)
		if err != nil {
			return err
		}
		src = body
	}
	defer src.Close()
	return importBlob(src, snap, func(r io.Reader) error { return p.r.pm.VolumeImport(ctx, volume, r) })
}

// importBlob decompresses a volume blob into imp, then checks the blob's
// compressed size and sha256 against the assignment's (each when given).
func importBlob(src io.Reader, snap *proto.VolumeSnapshot, imp func(io.Reader) error) error {
	h := sha256.New()
	cw := &countWriter{w: h}
	zr, err := zstd.NewReader(io.TeeReader(src, cw))
	if err != nil {
		return err
	}
	defer zr.Close()
	if err := imp(zr); err != nil {
		return err
	}
	// Drain what the decoder did not read, so size and hash cover everything.
	if _, err := io.Copy(cw, src); err != nil {
		return err
	}
	if snap.Size != 0 && cw.n != snap.Size {
		return fmt.Errorf("size mismatch: got %d bytes, want %d", cw.n, snap.Size)
	}
	if snap.SHA256 == "" {
		return nil
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != snap.SHA256 {
		return fmt.Errorf("checksum mismatch: got %s, want %s", got, snap.SHA256)
	}
	return nil
}

// ---- container --------------------------------------------------------------

// hardening is applied to every container. Isolation comes from the user
// namespace (--userns=auto: a unique unprivileged host UID range per
// container), dropped capabilities, no privilege escalation, private
// namespaces, and resource limits. The shim keeps just the capabilities it
// needs to drop to the workload user; the workload gets none of them if it
// runs as non-root.
// containment is what a workload and an image build (tenant code both)
// run under: their own user namespace, few capabilities, no privilege gain.
func containment(noNewPrivileges bool) []string {
	args := []string{
		"--userns=auto:size=65536",
		"--cap-drop=ALL",
		"--cap-add=CHOWN,DAC_OVERRIDE,FOWNER,SETUID,SETGID,KILL",
	}
	if noNewPrivileges {
		args = append(args, "--security-opt=no-new-privileges")
	}
	return args
}

func hardening(sp spec.RunSpec) []string {
	// Nested containers need newuidmap's file capabilities (see nested.go).
	return append(containment(!sp.Sandbox.NestedContainers),
		// Explicit, because a host's containers.conf may default them to
		// the host's namespaces.
		"--cgroups=enabled", "--cgroupns=private", "--ipc=private", "--uts=private", "--pid=private",
		"--restart=no",
		"--hostname=lux",
		"--init=false",
		"--log-driver=none",
	)
}

// Every placement gets a fresh writable layer, even on a same-host resume.
func (p *placement) createContainer(ctx context.Context, sp spec.RunSpec, image string, network podman.Network, prompt []spec.Attachment) error {
	if err := p.r.pm.Remove(ctx, containerName(p.runID)); err != nil {
		return err
	}
	p.r.allocateCpuset(p, sp.Resources.CPUs)
	if err := p.writeShimConfig(ctx, sp, prompt); err != nil {
		return err
	}
	id, err := p.r.pm.Create(ctx, p.createArgs(sp, image, network))
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.state.Container = id
	p.mu.Unlock()
	return p.saveState()
}

// createArgs is how the placement's container is made; the image is last.
func (p *placement) createArgs(sp spec.RunSpec, image string, network podman.Network) []string {
	args := hardening(sp)
	memory := fmt.Sprintf("%d", p.r.mem.limit(int64(sp.Resources.Memory)))
	args = append(args,
		"--name", containerName(p.runID),
		"--label", LabelManaged+"=true",
		"--label", LabelRun+"="+p.runID,
		"--label", LabelTenant+"="+p.tenantID,
		"--network", networkName(p.runID),
		"--user", "0:0",
		"--entrypoint", proto.ShimBinary,
		"-v", p.r.cfg.Shim+":"+proto.ShimBinary+":ro",
		"-v", runtimeVolume(p.runID)+":"+proto.ShimRunDir+":idmap",
		"--tmpfs", proto.ShimSecretsDir+":rw,size=16m,mode=0700,nosuid,nodev",
		// Service sockets: in memory, never in the image or a snapshot.
		"--tmpfs", proto.ShimServicesDir+":rw,size=1m,mode=0755,nosuid,nodev,noexec",
		"--cpus", fmt.Sprintf("%g", sp.Resources.CPUs),
		"--memory", memory,
		"--memory-swap", memory,
		"--pids-limit", fmt.Sprintf("%d", sp.Resources.Pids),
	)
	if set := p.cpuset(); set != "" {
		args = append(args, "--cpuset-cpus", set)
	}
	if sp.Sandbox.ReadOnlyRoot {
		args = append(args, "--read-only", "--read-only-tmpfs")
	}
	for _, v := range p.mounts() {
		args = append(args, "-v", v.Volume+":"+v.Path+":idmap")
	}
	args = append(args, dnsArgs(sp, network)...)
	args = append(args, p.extraArgs(sp)...)
	return append(args, image)
}

// withSizeEnv is the spec's env with the Run's size added for the
// workload: LUX_CPUS, its cpus as asked (cpu.max is that many CPUs' time),
// and LUX_MEMORY_LIMIT, memoryLimit in bytes down to whole pages, as
// cgroup v2 keeps memory.max. Neither is set when zero.
func withSizeEnv(env map[string]string, cpus float64, memoryLimit int64) map[string]string {
	out := make(map[string]string, len(env)+2)
	if cpus > 0 {
		out["LUX_CPUS"] = strconv.FormatFloat(cpus, 'f', -1, 64)
	}
	if page := int64(os.Getpagesize()); memoryLimit >= page {
		out["LUX_MEMORY_LIMIT"] = strconv.FormatInt(memoryLimit/page*page, 10)
	}
	maps.Copy(out, env)
	return out
}

// mounts are every volume the container mounts: the spec's, then the
// runner's engine stores.
func (p *placement) mounts() []volumeRef {
	return append(slices.Clone(p.state.Volumes), p.state.EngineVolumes...)
}

// writeShimConfig writes config.json for the shim; prompt is the first
// placement's prompt images (nil on a resume).
func (p *placement) writeShimConfig(ctx context.Context, sp spec.RunSpec, prompt []spec.Attachment) error {
	rt, err := p.r.mountpoint(ctx, runtimeVolume(p.runID))
	if err != nil {
		return err
	}
	user := sp.Workload.User
	if user == "" {
		user = fmt.Sprintf("%d:%d", p.user.UID, p.user.GID)
	}
	a := p.assign
	cfg := proto.ShimConfig{
		RunID:        p.runID,
		Epoch:        p.epoch,
		Adapter:      sp.Workload.Adapter,
		Command:      sp.Workload.Command,
		Prompt:       sp.Workload.Prompt,
		Workdir:      sp.Workload.Workdir,
		User:         user,
		Groups:       p.groups,
		TTY:          sp.Workload.TTY,
		Env:          withCpusetEnv(withSizeEnv(sp.Env, sp.Resources.CPUs, p.r.mem.limit(int64(sp.Resources.Memory))), p.cpuset()),
		GraceSec:     sp.Workload.Grace.Seconds(),
		Secrets:      sp.Secrets,
		ArtifactsDir: proto.ShimRunDir + "/" + stagingDir,
		MCPServers:   sp.Workload.MCPServers,
		Services:     sp.Workload.Services,
	}
	if sp.Git != nil && len(sp.Git.Repositories) > 0 {
		cfg.Checkpoint = &proto.CheckpointArgs{Dir: fmt.Sprintf("%s/checkpoints-%d", proto.ShimRunDir, p.epoch), MaxBytes: p.checkpointLimit()}
		for _, repo := range sp.Git.Repositories {
			cfg.Checkpoint.Repos = append(cfg.Checkpoint.Repos, proto.CheckpointRepo{Name: repo.Name, Path: repo.Path, Previous: p.assign.CheckpointRefs[repo.Name]})
		}
	}
	if sp.Init != nil {
		cfg.Init = sp.Init.Script
	}
	cfg.InputsDir, cfg.InputsRoot = sp.InputsDir(p.user.Home)
	cfg.Sync = p.sync
	cfg.RegistryProxy = p.registryProxy() != nil
	cfg.DelegateCgroup = sp.Sandbox.NestedContainers && sp.Sandbox.CgroupDelegation
	// Inner-container defaults need the delegated cgroup: without it inner
	// engines cannot make cgroups and their containers already sit in the
	// Run's, reading its limits.
	if cfg.DelegateCgroup {
		if p.r.shimOCIDefaults {
			if err := writeInnerDefaults(rt, p.r.mem.limit(int64(sp.Resources.Memory)), sp.Resources.CPUs); err != nil {
				return err
			}
			cfg.Env = innerDefaultsEnv(cfg.Env, sp.Env)
		} else {
			p.r.noOCIDefaults.Do(func() {
				p.r.log.Warn("this runner's --shim lacks " + proto.ShimCapOCIDefaults + ": containers nested Runs start get no default limits (docs/podman.md)")
			})
		}
	}
	if b := sp.Workload.BeforeStop; b != nil {
		cfg.BeforeStop = b.Command
		cfg.BeforeStopTimeoutSec = b.Timeout.Seconds()
	}
	if a.Resume != nil {
		cfg.Resume = true
		cfg.SessionID = a.Resume.SessionID
		if sp.Workload.Resume != nil {
			cfg.ResumeCommand = sp.Workload.Resume.Command
		}
	}
	// Restoring files before an agent has a session still needs its prompt.
	if !cfg.AgentResume() {
		cfg.PromptAttachments = prompt
	}
	for _, v := range p.mounts() {
		cfg.VolumePaths = append(cfg.VolumePaths, v.Path)
	}
	cfg.MadeParents = p.made
	for i := range cfg.Secrets {
		cfg.Secrets[i].Value = ""
	}
	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	// Previous placements' exit files would confuse the new shim's owner.
	os.Remove(filepath.Join(rt, proto.ExitFile(p.epoch)))
	return os.WriteFile(filepath.Join(rt, "config.json"), b, 0o644)
}

// ---- shim socket ------------------------------------------------------------

func (p *placement) socketPath(ctx context.Context) (string, error) {
	rt, err := p.r.mountpoint(ctx, runtimeVolume(p.runID))
	if err != nil {
		return "", err
	}
	return filepath.Join(rt, "shim.sock"), nil
}

func (p *placement) dialShim(ctx context.Context) error {
	path, err := p.socketPath(ctx)
	if err != nil {
		return err
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		c, err := net.Dial("unix", path)
		if err == nil {
			p.mu.Lock()
			p.shimConn, p.shimEnc = c, json.NewEncoder(c)
			p.mu.Unlock()
			go p.readShim(c)
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("shim socket: %w", err)
		}
		st, _ := p.r.pm.Inspect(ctx, p.container())
		if st.Exists && !st.Running {
			return errors.New("container exited before the shim was ready")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// readShim drains replies; they only matter for debugging.
func (p *placement) readShim(c net.Conn) {
	sc := bufio.NewScanner(c)
	for sc.Scan() {
		var m proto.ShimMsg
		if json.Unmarshal(sc.Bytes(), &m) == nil && !m.OK && m.Error != "" {
			p.logf("shim error", "type", m.Type, "err", m.Error)
		}
	}
}

// errShimFrozen: the container was left paused (frozen): its shim reads
// nothing until it is resumed.
var errShimFrozen = errors.New("the container is paused")

// sendShim writes m to the shim. It waits for a live export under way
// (the shim is frozen while it runs), and never holds p.mu while it
// writes: the heartbeat (liveState) and every lookup of the placement go
// on while the shim is slow to read.
func (p *placement) sendShim(m proto.ShimMsg) error {
	p.execMu.RLock()
	defer p.execMu.RUnlock()
	if p.frozen.Load() {
		return errShimFrozen
	}
	p.shimMu.Lock()
	defer p.shimMu.Unlock()
	p.mu.Lock()
	enc := p.shimEnc
	p.mu.Unlock()
	if enc == nil {
		return errors.New("shim not connected")
	}
	shimWriting(m)
	return enc.Encode(m)
}

// shimWriting is called as sendShim starts writing m, with its locks held.
// A variable for tests.
var shimWriting = func(proto.ShimMsg) {}

func (p *placement) closeShim() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.shimConn != nil {
		p.shimConn.Close()
		p.shimConn, p.shimEnc = nil, nil
	}
}

func (p *placement) startShim(ctx context.Context, a *proto.Assign) error {
	if err := p.dialShim(ctx); err != nil {
		return err
	}
	if err := p.sendShim(proto.ShimMsg{Type: proto.ShimStart, Secrets: a.Secrets, Input: a.Input}); err != nil {
		return err
	}
	// The servers luxd sent before the shim was there (the shim starts
	// them once init is done).
	p.sendServers()
	return nil
}

// ---- control ------------------------------------------------------------

func (p *placement) requestStop(ctx context.Context, reason string) {
	p.mu.Lock()
	// A terminate overrides an earlier stop's reason ("cancel" from an older
	// luxd); a spot reclamation overrides any and is never overridden.
	overrides := reason == "terminate" || reason == "cancel" || reason == stopSpotReclaim
	if p.stopWhy != stopSpotReclaim && (p.stopWhy == "" || overrides) {
		p.stopWhy = reason
	}
	phase := p.phase
	if reason == stopSpotReclaim {
		// Persisted with the stop reason, before anything is signalled.
		p.fixReclaimLocked()
	}
	if p.state != nil {
		p.state.StopReason = p.stopWhy
		_ = p.saveStateLocked()
	}
	if phase == "starting" && p.cancelStart != nil {
		p.cancelStart()
	}
	// A live snapshot under way would compete with the exit snapshot for
	// the disk: the exit snapshot is the newer state.
	live := p.cancelLive != nil
	if live {
		p.cancelLive()
	}
	p.mu.Unlock()
	// Nor are earlier ones uploaded: luxd makes none of them the Run's
	// once it is stopping.
	if live {
		p.dropLive()
	}
	p.wake()
	if reason == stopSpotReclaim {
		// Every phase: a starting or building placement is cancelled above,
		// a running one is signalled now, and the container dies at the
		// first notice's deadline whatever else happens.
		if phase == "running" {
			p.setPhase("stopping")
			go p.report(ctx, proto.MsgStatus, proto.Status{State: "stopping"})
		}
		p.reclaim(ctx)
		return
	}
	switch {
	case phase == "running":
		p.setPhase("stopping")
		go p.report(ctx, proto.MsgStatus, proto.Status{State: "stopping"})
		p.sendStop(ctx, reason)
	case phase == "stopping" && reason == "preempt":
		// Already stopping, perhaps with a long grace: the host is going,
		// so the shim shortens it.
		p.sendStop(ctx, reason)
	}
}

func (p *placement) pendingStop() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stopWhy
}

// terminateStop: a stop reason that ends the Run for good ("cancel" is
// what an older luxd sends for a terminate).
func terminateStop(why string) bool { return why == "terminate" || why == "cancel" }

// sendStop asks the shim for a graceful stop; if the shim cannot be
// reached, Podman stops the container (SIGTERM, then SIGKILL after grace).
func (p *placement) sendStop(ctx context.Context, reason string) {
	grace := 30 * time.Second
	if p.assign != nil {
		grace = p.assign.Spec.Workload.Grace.Duration
	}
	short := p.r.evictionGrace(grace)
	if p.stopFrozen(ctx, reason) {
		return
	}
	if err := p.sendShim(proto.ShimMsg{Type: proto.ShimStop, Reason: reason, GraceSec: short.Seconds()}); err != nil {
		// Frozen meanwhile: the stop ended a live export whose unpause then
		// failed, while it waited for that export. podman stop would be
		// refused for the paused container.
		if errors.Is(err, errShimFrozen) && p.stopFrozen(ctx, reason) {
			return
		}
		if ctr := p.container(); ctr != "" {
			go p.r.pm.Stop(context.WithoutCancel(ctx), ctr, min(grace, short))
		}
	}
}

func (p *placement) input(ctx context.Context, in proto.Input) {
	if err := p.sendShim(proto.ShimMsg{Type: proto.ShimInput, Input: &in}); err != nil {
		go p.report(ctx, proto.MsgAdapterEvent, proto.AdapterEvent{InputAck: in.RequestID, InputPhase: proto.InputFailed, InputError: "workload not reachable: " + err.Error()})
	}
}

func (p *placement) interrupt(ctx context.Context) {
	_ = p.sendShim(proto.ShimMsg{Type: proto.ShimInterrupt})
}

// kill ends a stale placement at once: its Run lives elsewhere now.
func (p *placement) kill(ctx context.Context) {
	if ctr := p.container(); ctr != "" {
		_ = p.r.pm.Kill(ctx, ctr, "KILL")
	}
}

// ---- events from the output file --------------------------------------------

// tailEvents follows the placement's output file and forwards what the
// adapter learned (session id, idle/busy, input acks) to luxd, and the
// artifacts the workload published. It returns once the container has
// exited and every record is handled.
func (p *placement) tailEvents(ctx context.Context, exited <-chan struct{}) {
	path, err := p.outputPath(ctx, p.epoch)
	if err != nil {
		return
	}
	done := func() bool {
		select {
		case <-exited:
			return true
		default:
		}
		return false
	}
	// Published artifacts are handled in order, off the tailer (a large one
	// takes a while to store); all of them before tailEvents returns, so
	// before finish reports the placement's snapshot.
	// Once maxPublished records are pending (luxd unreachable), the tailer
	// blocks on this send, and with it idle/busy and input-ack events.
	pub := make(chan proto.StagedArtifact, maxPublished)
	pubDone := make(chan struct{})
	go func() {
		defer close(pubDone)
		for a := range pub {
			p.onPublished(ctx, a)
		}
	}()
	defer func() { close(pub); <-pubDone }()
	_ = tailRecords(ctx, path, 0, true, done, func(rec proto.Record) error {
		if rec.Ch == "server" {
			p.onServerRecord(ctx, rec)
			return nil
		}
		if rec.Ch != "event" {
			return nil
		}
		var ev struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}
		if json.Unmarshal(rec.Event, &ev) != nil {
			return nil
		}
		var d struct {
			SessionID string `json:"sessionId"`
			Activity  string `json:"activity"`
			RequestID string `json:"requestId"`
			Error     string `json:"error"`
			Text      string `json:"text"`
			Truncated bool   `json:"truncated"`
			Phase     string `json:"phase"`
			Lands     string `json:"lands"`
			Receipt   bool   `json:"receipt"`
			// Attachments: metadata only (lux.input, lux.input.failed).
			Attachments []spec.AttachmentMeta `json:"attachments"`
		}
		_ = json.Unmarshal(ev.Data, &d)
		var ae *proto.AdapterEvent
		switch ev.Type {
		case proto.EvSession:
			p.mu.Lock()
			p.session = d.SessionID
			p.mu.Unlock()
			ae = &proto.AdapterEvent{SessionID: d.SessionID}
		case proto.EvActivity:
			p.noteActivity(d.Activity)
			ae = &proto.AdapterEvent{Activity: d.Activity}
		case proto.EvInputAck:
			ae = &proto.AdapterEvent{InputAck: d.RequestID, InputPhase: d.Phase, InputError: d.Error, InputText: d.Text,
				InputTruncated: d.Truncated, InputLands: d.Lands, InputReceipt: d.Receipt, InputAttachments: d.Attachments}
		case proto.EvInputConsumed:
			ae = &proto.AdapterEvent{InputProgress: &proto.InputProgress{RequestID: d.RequestID, Phase: proto.InputConsumed}}
		case proto.EvInputFailed:
			ae = &proto.AdapterEvent{InputProgress: &proto.InputProgress{RequestID: d.RequestID, Phase: proto.InputFailed, Error: d.Error, Attachments: d.Attachments}}
		case proto.EvSync:
			p.onSyncRecord(ctx, ev.Data)
		case proto.EvSessionLost:
			// The session the placement was given is not resumed: the one
			// the agent reports next is the Run's.
			p.mu.Lock()
			p.sessionLost = true
			p.mu.Unlock()
			var lost map[string]any
			_ = json.Unmarshal(ev.Data, &lost)
			go func() {
				_ = p.reportRetrying(context.WithoutCancel(ctx), proto.RunEvent{Type: proto.RunEvSessionLost, Data: lost})
			}()
		case proto.EvSyncFallback:
			// Off the tailer: bundling takes long, and records keep coming.
			go p.onSyncFallback(ctx, ev.Data)
		case proto.EvWorkload:
			if d.Phase == "start" {
				p.mark("workloadStarted")
				go p.report(ctx, proto.MsgStatus, p.runningStatus())
			}
		case proto.EvArtifact:
			var a proto.StagedArtifact
			if json.Unmarshal(ev.Data, &a) == nil {
				pub <- a
			}
		case proto.EvRegistry:
			p.onRegistryRecord(rec.Time, ev.Data)
		case proto.EvMemoryOOMKill:
			p.onOOMKill(ctx, ev.Data)
		}
		if ae != nil {
			c, cancel := context.WithTimeout(ctx, time.Minute)
			_ = p.report(c, proto.MsgAdapterEvent, ae)
			cancel()
		}
		return nil
	})
}

// onOOMKill reports the shim's memory.oom_kill record as the placement's
// Run event, once per count: a runner restart re-reads the output file
// from its start, and state.json keeps the count luxd has acked.
func (p *placement) onOOMKill(ctx context.Context, data json.RawMessage) {
	var d struct {
		Count      int64  `json:"count"`
		LimitBytes *int64 `json:"limitBytes"`
	}
	if json.Unmarshal(data, &d) != nil || d.Count <= 0 {
		return
	}
	p.mu.Lock()
	seen := p.oomKills
	if p.state != nil {
		seen = max(seen, p.state.OOMKillsReported)
	}
	if d.Count <= seen {
		p.mu.Unlock()
		return
	}
	p.oomKills = d.Count
	ev := map[string]any{"count": d.Count}
	limit := p.memoryLimit
	if d.LimitBytes != nil {
		limit = *d.LimitBytes
	}
	if limit > 0 {
		ev["limitBytes"] = limit
	}
	p.oomPending = append(p.oomPending, oomKill{count: d.Count, data: ev})
	start := !p.oomSending
	p.oomSending = true
	p.mu.Unlock()
	if start {
		go p.deliverOOMKills(context.WithoutCancel(ctx))
	}
}

// oomKill is a memory.oom_kill count waiting to be delivered.
type oomKill struct {
	count int64
	data  map[string]any
}

// deliverOOMKills reports the pending counts in order, each retried until
// luxd acks it (reportRetrying, as disk.exceeded), off the tailer. Only an
// acked count goes to state.json; a fenced-off placement drops the rest.
func (p *placement) deliverOOMKills(ctx context.Context) {
	for {
		p.mu.Lock()
		if len(p.oomPending) == 0 {
			p.oomSending = false
			p.mu.Unlock()
			return
		}
		k := p.oomPending[0]
		p.oomPending = p.oomPending[1:]
		p.mu.Unlock()
		if err := p.reportRetrying(ctx, proto.RunEvent{Type: proto.EvMemoryOOMKill, Data: k.data}); err != nil {
			p.mu.Lock()
			p.oomPending, p.oomSending = nil, false
			p.mu.Unlock()
			return
		}
		p.mu.Lock()
		if p.state != nil && k.count > p.state.OOMKillsReported {
			p.state.OOMKillsReported = k.count
			_ = p.saveStateLocked()
		}
		p.mu.Unlock()
	}
}

func (p *placement) outputPath(ctx context.Context, epoch int) (string, error) {
	rt, err := p.r.mountpoint(ctx, runtimeVolume(p.runID))
	if err != nil {
		return "", err
	}
	return filepath.Join(rt, proto.OutputFile(epoch)), nil
}

// tailRecords reads records with seq > since from an output file, calling
// fn for each. With follow, it waits for more until done() or ctx ends.
func tailRecords(ctx context.Context, path string, since int64, follow bool, done func() bool, fn func(proto.Record) error) error {
	var f *os.File
	for {
		var err error
		f, err = openRegular(path)
		if err == nil {
			break
		}
		if !follow || done() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	defer f.Close()
	rd := bufio.NewReaderSize(f, 64<<10)
	var partial []byte
	for {
		line, err := rd.ReadBytes('\n')
		if len(line) > 0 {
			partial = append(partial, line...)
			if partial[len(partial)-1] == '\n' {
				var rec proto.Record
				if json.Unmarshal(partial, &rec) == nil && rec.Seq > since {
					if err := fn(rec); err != nil {
						return err
					}
				}
				partial = partial[:0]
			}
		}
		if err == io.EOF {
			if !follow || done() {
				// One more pass: records written just before done.
				if follow {
					follow = false
					continue
				}
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		if err != nil {
			return err
		}
	}
}

// ---- usage ------------------------------------------------------------------

// usage is what a heartbeat reports: the cgroup's counters, which are
// cheap file reads and kept by the kernel, plus the last disk and network
// sample (see sampleSlow).
func (p *placement) usage() *proto.Usage {
	p.mu.Lock()
	defer p.mu.Unlock()
	u := &proto.Usage{PeakDiskBytes: p.peakDisk, NetRxBytes: p.netRx, NetTxBytes: p.netTx, Net: p.netClasses.value()}
	if p.cgroup != "" {
		if cu, err := podman.CgroupUsage(p.cgroup); err == nil {
			u.PeakMemoryBytes, u.PeakPids, u.CPUSeconds = cu.PeakMemoryBytes, cu.PeakPids, cu.CPUSeconds
			u.MemoryBytes, u.Pids = cu.MemoryBytes, cu.Pids
			u.CPUCores, u.PeakCPUCores = p.cpuPeak.observe(cu.CPUSeconds, time.Now())
			u.CPUStallSeconds, u.MemoryStallSeconds, u.MemoryFullStallSeconds = cu.CPUStall, cu.MemoryStall, cu.MemoryFullStall
			u.IOStallSeconds, u.IOFullStallSeconds = cu.IOStall, cu.IOFullStall
		}
	}
	return u
}

// minCPUInterval is the shortest wall time a CPU rate is taken over: two
// readings closer than this (an exit report right after a heartbeat) would
// turn scheduling jitter into a peak.
const minCPUInterval = time.Second

// cpuPeak is the highest CPU rate, in cores, seen between two consecutive
// readings of one placement's cgroup counter. It only grows.
type cpuPeak struct {
	at      time.Time
	seconds float64
	peak    *float64
}

// observe takes a reading of the CPU counter. It returns the rate over the
// interval this reading ends (nil when none was taken: the first reading,
// or one under minCPUInterval after the last) and the peak so far.
func (c *cpuPeak) observe(seconds float64, at time.Time) (last, peak *float64) {
	switch {
	case c.at.IsZero() || seconds < c.seconds:
		// The first reading, or a counter that went back (a new cgroup).
		c.at, c.seconds = at, seconds
	case at.Sub(c.at) >= minCPUInterval:
		r := (seconds - c.seconds) / at.Sub(c.at).Seconds()
		last = &r
		if c.peak == nil || r > *c.peak {
			c.peak = &r
		}
		c.at, c.seconds = at, seconds
	}
	if c.peak != nil {
		v := *c.peak
		peak = &v
	}
	return last, peak
}

// sampleSlow measures what costs real work: disk use (walking every mounted
// volume, engine stores included, and podman sizing the writable layer) and
// network counters, all at once. Run off the heartbeat path, on its own
// schedule; a probe whose ctx ends counts as failed, so the sample is
// partial.
func (p *placement) sampleSlow(ctx context.Context) {
	p.mu.Lock()
	var vols []volumeRef
	var ctr string
	if p.state != nil {
		vols, ctr = p.mounts(), p.state.Container
	}
	p.mu.Unlock()
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		disk, rw int64
		state    int64 // the state volumes' share of disk
		stateErr bool  // a state volume's probe failed
		rwOK     bool  // the writable layer's probe answered
		probeErr error // the first failing probe's error
		st       podman.Stats
		statsOK  bool
	)
	add := func(kind string, n int64, err error) {
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			if probeErr == nil {
				probeErr = err
			}
			stateErr = stateErr || kind == "state"
			return
		}
		disk += n
		if kind == "state" {
			state += n
		}
	}
	for _, v := range vols {
		if v.Kind == "cache" {
			continue
		}
		wg.Go(func() {
			mp, err := p.r.mountpoint(ctx, v.Volume)
			if err != nil {
				add(v.Kind, 0, err)
				return
			}
			n, err := dirSize(ctx, mp)
			add(v.Kind, n, err)
		})
	}
	if ctr != "" {
		wg.Go(func() {
			out, err := p.r.pm.Run(ctx, "container", "inspect", "--size", "--format", "{{.SizeRw}}", ctr)
			var n int64
			if err == nil {
				_, err = fmt.Sscan(strings.TrimSpace(string(out)), &n)
			}
			if err == nil {
				rw, rwOK = n, true
			}
			add("", n, err)
		})
		wg.Go(func() {
			var err error
			st, err = p.r.pm.Stats(ctx, ctr)
			statsOK = err == nil
		})
	}
	wg.Wait()
	// A partial sum is a lower bound: over the limit it is conclusive, at or
	// under it would wrongly restart the grace.
	l := p.diskLimit()
	conclusive := probeErr == nil || (l.Nominal > 0 && disk > l.Effective)
	if conclusive {
		p.checkDisk(ctx, disk, time.Now())
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if rwOK {
		p.lastRw = rw
	}
	// The state volumes' bytes, for the live snapshots' size bound; 0
	// (unknown) unless each of their probes answered.
	p.lastState = 0
	if !stateErr {
		p.lastState = state
	}
	if !conclusive {
		// Unknown, not the last value: an earlier sample over the limit must
		// not make a Run that since went under it the guard's victim.
		p.lastDisk = 0
	}
	if probeErr != nil && l.Nominal > 0 && p.phase == "running" && !p.diskProbeFailed {
		p.diskProbeFailed = true
		p.logf("a disk use probe failed; a sample counts against the disk limit only if what was measured is over it (logged once per placement)",
			"err", probeErr)
	}
	p.peakDisk = max(p.peakDisk, disk)
	if statsOK {
		p.netRx, p.netTx = max(p.netRx, st.NetInput), max(p.netTx, st.NetOutput)
	}
}

// diskLimit is what this placement's disk is held to: its resources.disk,
// scaled to the host's share when the runner scales disk (diskScale).
func (p *placement) diskLimit() disklimit.Limit {
	if p.assign == nil {
		return disklimit.Limit{}
	}
	l := disklimit.Unscaled(p.assign.Spec.Resources)
	if d := p.r.disk; d.on {
		l.Effective, l.Factor, l.Scaled = d.limit(l.Nominal), d.factor(), true
	}
	return l
}

// checkDisk reports a Run over its disk limit (its writable layer and state
// volumes) once it has been over for its resources.diskGrace, or, on a host
// that does not scale disk, at once at disklimit.CeilingFactor times the
// limit: luxd stops it, and it ends failed, snapshotted as usual. Reported
// once per placement. Every conclusive sample is kept for the disk guard.
func (p *placement) checkDisk(ctx context.Context, used int64, now time.Time) {
	if p.assign == nil {
		return
	}
	limit := p.diskLimit()
	p.mu.Lock()
	if (p.lastDisk > limit.Effective) != (used > limit.Effective) {
		p.r.diskChanged()
	}
	p.lastDisk = used
	if p.phase != "running" {
		p.mu.Unlock()
		return
	}
	v := p.disk.Sample(limit, used, now)
	p.mu.Unlock()
	switch v.Step {
	case disklimit.WentOver:
		p.logf("over its disk limit; stopping it unless it drops back under within its grace",
			"used", used, "limit", v.Of.Effective, "nominalLimit", v.Of.Nominal, "factor", v.Of.Factor,
			"grace", v.Of.Grace, "remaining", v.Remaining.Round(time.Second))
	case disklimit.BackUnder:
		p.logf("back under its disk limit", "used", used, "limit", v.Of.Effective)
	case disklimit.Exceeded:
		p.logf("over its disk limit", "used", used, "limit", v.Of.Effective, "nominalLimit", v.Of.Nominal, "factor", v.Of.Factor,
			"grace", v.Of.Grace, "ceiling", v.Ceiling)
		go p.reportRetrying(context.WithoutCancel(ctx), proto.RunEvent{Type: proto.EvDiskExceeded, Data: v.EventData(used)})
	}
}

// dirSize is the bytes of the regular files under root, a hardlinked file
// once (image stores hardlink layer files). The error is root's own, or
// ctx's once it ends mid-walk: files under it that vanish or cannot be
// read mid-walk are skipped.
func dirSize(ctx context.Context, root string) (int64, error) {
	var n int64
	seen := map[uint64]bool{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil && path == root {
			return err
		}
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		if err == nil && d.Type().IsRegular() {
			if fi, err := d.Info(); err == nil {
				if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
					if seen[st.Ino] {
						return nil
					}
					seen[st.Ino] = true
				}
				n += fi.Size()
			}
		}
		return nil
	})
	return n, err
}

// ---- snapshot -----------------------------------------------------------

// snapshot exports every state volume (zstd), compresses the output file,
// and records them for upload. The local volumes now hold exactly this
// snapshot, so a resume here moves nothing. A Run whose resumePolicy is
// never, one whose resumePolicy is transient stopped for anything but a
// move (spec.ExportsOnStop), or whose placement ends in a terminate, is not
// resumed, so its state volumes are not exported: its manifest lists none,
// and no local copy is claimed. exportCtx covers the volume exports only.
func (p *placement) snapshot(ctx, exportCtx context.Context) (result *proto.SnapshotDone, resultErr error) {
	snapID := ids.New(ids.Snapshot)
	started := time.Now()
	p.snapshotObservation(ctx, "snapshot.local.started", map[string]any{"snapshot_id": snapID})
	defer func() {
		outcome, terminal := snapshotOutcome(resultErr, exportCtx)
		p.snapshotObservation(ctx, "snapshot.local."+terminal, map[string]any{
			"snapshot_id": snapID, "elapsed_ms": time.Since(started).Milliseconds(), "outcome": outcome,
		})
	}()
	rec := &snapshotRecord{RunID: p.runID, Epoch: p.epoch, Created: time.Now().UnixMilli()}
	sd := &proto.SnapshotDone{Manifest: proto.Manifest{SnapshotID: snapID, RunID: p.runID, Epoch: p.epoch, Volumes: []proto.VolumeSnapshot{}}}
	sd.Manifest.SessionID = p.sessionID()
	// Decided once, here: a terminate arriving after this still gets the
	// volumes exported and uploaded.
	stop := p.pendingStop()
	exportVolumes := (p.assign == nil || spec.ExportsOnStop(p.assign.Spec.ResumePolicy, stop)) && !terminateStop(stop)
	if exportVolumes && spec.IsMoveStop(stop) {
		sd.Manifest.MoveStop = stop
		rec.MoveStop = stop
	}
	if exportVolumes {
		vols, uploads, err := p.exportStateVolumes(ctx, exportCtx, snapID, p.state.Volumes, false)
		if err != nil {
			return nil, err
		}
		sd.Manifest.Volumes, rec.Uploads = vols, uploads
	}
	// Output.
	if path, err := p.outputPath(ctx, p.epoch); err == nil {
		if f, err := openRegular(path); err == nil {
			blobID := ids.New(ids.Blob)
			size, sum, err := p.r.writeBlob(blobID, func(w io.Writer) error { _, err := io.Copy(w, f); return err })
			f.Close()
			if err == nil {
				sd.Output = &proto.BlobInfo{BlobID: blobID, Size: size, SHA256: sum}
				rec.Uploads = append(rec.Uploads, pendingUpload{BlobID: blobID, Path: p.r.blobPath(blobID), Size: size})
			}
		}
	}
	arts, err := p.collectArtifacts(ctx)
	if err != nil {
		p.event(ctx, "artifacts.failed", map[string]any{"error": err.Error()})
	}
	for _, a := range arts {
		sd.Artifacts = append(sd.Artifacts, a)
		rec.Uploads = append(rec.Uploads, pendingUpload{BlobID: a.BlobID, Path: p.r.blobPath(a.BlobID), Size: a.Size})
	}
	if p.state.Exit != nil {
		sd.OutputSeq = p.state.Exit.OutputSeq
	}
	if err := p.r.saveSnapshotRecord(snapID, rec); err != nil {
		return nil, err
	}
	p.mu.Lock()
	if exportVolumes {
		p.state.VolumesSnapshot, p.state.VolumesEpoch = snapID, p.epoch
	} else {
		// The volumes match no manifest: heartbeats list no local copy, and
		// prepareVolumes never reuses them for a resume.
		p.state.VolumesSnapshot = ""
	}
	p.mu.Unlock()
	_ = p.saveState()
	return sd, nil
}

// snapshotObservation sends bounded, best-effort telemetry, not lifecycle reports.
// Only bounded identifiers and measurements belong here, never exporter errors.
func (p *placement) snapshotObservation(ctx context.Context, typ string, data map[string]any) {
	args := []any{"run", p.runID, "epoch", p.epoch}
	for key, value := range data {
		args = append(args, key, value)
	}
	p.r.log.Info(typ, args...)
	go func() {
		c, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		// A delayed telemetry reply must not fence a finished placement or
		// overwrite the next epoch's run state.
		_ = p.r.conn.Report(c, proto.Frame{Type: proto.MsgRunEvent, RunID: p.runID, Epoch: p.epoch,
			Data: proto.Marshal(proto.RunEvent{Type: typ, Data: data})})
	}()
}

func snapshotOutcome(err error, exportCtx context.Context) (outcome, terminal string) {
	if err == nil {
		return "success", "completed"
	}
	if exportCtx.Err() != nil {
		return "cancelled", "failed"
	}
	return "failed", "failed"
}

// sessionID is the latest session id the adapter reported (seen by
// tailEvents), or the one this placement resumed, unless the adapter said
// that one was lost.
func (p *placement) sessionID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.session == "" && !p.sessionLost && p.assign != nil && p.assign.Resume != nil {
		return p.assign.Resume.SessionID
	}
	return p.session
}
