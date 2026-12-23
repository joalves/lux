// Package runner is lux-runner: the agent on every host. It dials luxd,
// takes placements, runs them in hardened Podman containers with lux-shim
// as PID 1, relays their output, snapshots their state volumes whenever a
// container exits, and uploads what luxd needs to resume them elsewhere.
//
// Podman is daemonless: every container has its own conmon, so restarting
// the runner does not touch running containers. On start the runner
// re-adopts them by label.
package runner

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/marcioapm/lux/internal/egress"
	"github.com/marcioapm/lux/internal/gitws"
	"github.com/marcioapm/lux/internal/hoststat"
	"github.com/marcioapm/lux/internal/podman"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/version"
)

type Config struct {
	URL     string
	Token   string
	Name    string
	DataDir string
	Shim    string
	Labels  map[string]string
	MaxRuns int
	CPUs    float64
	// Memory is the memory offered to the scheduler: the machine's gross
	// size, in which Runs ask. Their containers get their share of
	// MemTotal - MemoryHeadroom (memoryScale).
	Memory         int64
	MemoryHeadroom int64
	// Disk offered for Runs' writable layers and volumes, reserved by the
	// scheduler from their resources.disk (0: not reserved; each Run's
	// limit still applies).
	Disk int64
	// DiskHeadroom, when given (0 included) with a Disk, makes Disk a
	// nominal size: each Run's disk limit is its share of the filesystem
	// less this (diskScale). nil: limits are resources.disk as asked.
	DiskHeadroom *int64
	// DiskLowFree and DiskRecoverFree are the low-free-space guard's
	// watermarks (diskGuard), on only with disk scaling. Zero: the
	// defaults, DefaultDiskLowFree and DefaultDiskRecoverFree.
	DiskLowFree, DiskRecoverFree FreeMark
	// ProviderID is the cloud instance id, for provisioned hosts.
	ProviderID string
	// ForcePoll uses the HTTP polling transport even if WebSocket works.
	ForcePoll bool
	// HostTTL is how long local snapshot copies are kept after upload.
	HostTTL time.Duration
	// EC2IMDS is the EC2 instance metadata endpoint to watch for a spot
	// interruption notice ("" does not watch).
	EC2IMDS string
	// UsageEvery is how often disk and network use are sampled, which
	// bounds how far past its disk limit a Run can write (default 15s).
	UsageEvery time.Duration
	// ImageDiskHigh is the percentage of the disk holding Podman's storage
	// over which the GC removes lux's unused images, least recently used
	// first (0: off).
	ImageDiskHigh float64
	// Nested offers nested containers (sandbox.nestedContainers): the host
	// is labelled nested=true, and such Runs get what rootless Podman
	// inside them needs (see nested.go).
	Nested bool
	// Cpuset pins each Run's container to ceil(resources.cpus) CPUs of
	// the runner's own affinity mask (cpusetFor).
	Cpuset bool
	// AssignHold is test-only (LUX_TEST_ASSIGN_HOLD): while the file it
	// names exists, each assignment is held before it is taken up and
	// acked. See holdAssignment and noteUnknownEpoch.
	AssignHold string
}

type Runner struct {
	cfg Config
	log *slog.Logger
	// proc reads the runner's own process for its heartbeats.
	proc  hoststat.ProcessSampler
	pm    *podman.Podman
	conn  *conn
	api   *api
	shimV string
	// lease is luxd's host lease (its Welcome says), read by the heartbeat
	// loop: a time.Duration, 0 until then.
	lease atomic.Int64

	mu         sync.Mutex
	placements map[string]*placement // by run id
	subs       map[string]context.CancelFunc
	uploads    *uploader
	control    *serialQueues
	egress     *egress.Firewall
	// netMu serializes counter readings (a sample, a Run's final reading
	// before its counters go) and guards hostNet: a reading taken before a
	// final one must not land after it and look like a reset.
	netMu         sync.Mutex
	hostNet       netBaseline
	hostNetSeeded bool
	hostNetKnown  bool
	hostNetBoot   string
	images        *imageUse
	cacheOnce     sync.Once
	caches        *cacheUse
	graph         string // Podman's graph root, once asked
	graphOnce     sync.Once
	// imagesDirPath: containers/storage's image metadata directory, once
	// Podman has said (imagesDir).
	imagesDirMu   sync.Mutex
	imagesDirPath string
	// recordMu serializes read-modify-write of snapshot records (uploader,
	// discard, report).
	recordMu sync.Mutex
	// liveExport: one live snapshot export at a time on the host
	// (livesnapshot.go). Under liveMu: the placement whose export is under
	// way, and what ends it; liveClosed, the runner is exiting.
	liveExport sync.Mutex
	liveMu     sync.Mutex
	liveOwner  *placement
	liveCancel context.CancelFunc
	liveClosed bool
	streams    streams
	// nestedSeccomp is the seccomp profile for nested-containers Runs, or
	// "" if this host does not offer them.
	nestedSeccomp string
	// nestedAppArmor: the host's AppArmor denies unconfined processes new
	// user namespaces (see nested.go), so nested Runs run unconfined by it.
	nestedAppArmor bool
	git            *gitws.Manager
	mounts         sync.Map // volume name → mountpoint
	// evictBy is when the provider takes this host away (zero: not
	// evicting). Stops before it get a grace that leaves time to snapshot
	// and upload.
	evictBy atomic.Pointer[evicting]
	// runnerSHA256, shimSHA256: this runner's own binary and its --shim,
	// hashed once at startup (a self-update replaces the file, not this
	// process, so the hash is stable for the process's life).
	runnerSHA256, shimSHA256 string
	// shimSyncModes: its --shim applies a sync's mode (shimKnowsSyncModes),
	// asked once at startup like shimSHA256.
	shimSyncModes bool
	// shimReclaim: its --shim answers spot reclamation (shimKnowsReclaim).
	shimReclaim bool
	// shimOCIDefaults: its --shim has the nested precreate hook
	// (shimKnowsOCIDefaults); without it nested Runs get no hook, and
	// noOCIDefaults warns of that once.
	shimOCIDefaults bool
	noOCIDefaults   sync.Once
	shimRegistry    bool // its --shim serves the registry proxy
	// mem scales a Run's resources.memory to its container's limit.
	mem memoryScale
	// disk scales a Run's resources.disk to the limit it is held to.
	disk diskScale
	// guard is the low-free-space guard; nil without disk scaling.
	guard *diskGuard
	// diskChanges counts changes the guard acts on (placements, snapshot
	// records, a sample crossing its limit): diskGen.
	diskChanges atomic.Uint64
	// hbNow asks heartbeatLoop for a heartbeat now (kickHeartbeat).
	hbNow chan struct{}
	// handover, when set, replaces handoverWait's bound. Tests only.
	handover time.Duration
	// guardTick, when set, replaces guardEvery. Tests only.
	guardTick time.Duration
	// hostCPUs: the CPUs Runs are pinned within (--cpuset); nil: not pinned.
	hostCPUs []int
}

// mountpoint is where a volume's data is on this host. It never changes for
// a volume's life, so it is looked up once (each lookup forks podman).
func (r *Runner) mountpoint(ctx context.Context, volume string) (string, error) {
	if mp, ok := r.mounts.Load(volume); ok {
		return mp.(string), nil
	}
	mp, err := r.pm.VolumeMountpoint(ctx, volume)
	if err != nil {
		return "", err
	}
	r.mounts.Store(volume, mp)
	return mp, nil
}

func (r *Runner) forgetMountpoint(volume string) { r.mounts.Delete(volume) }

func New(cfg Config, log *slog.Logger) (*Runner, error) {
	if cfg.Name == "" {
		h, _ := os.Hostname()
		cfg.Name = h
	}
	if cfg.MaxRuns == 0 {
		cfg.MaxRuns = 16
	}
	if cfg.CPUs == 0 {
		cfg.CPUs = float64(runtime.NumCPU())
	}
	total := memTotal()
	if cfg.Memory == 0 {
		cfg.Memory = total
	}
	mem, err := newMemoryScale(total, cfg.MemoryHeadroom, cfg.Memory)
	if err != nil {
		return nil, err
	}
	log.Info("memory", "memTotal", total, "headroom", cfg.MemoryHeadroom, "capacity", cfg.Memory, "factor", mem.factor())
	if cfg.UsageEvery == 0 {
		cfg.UsageEvery = 15 * time.Second
	}
	if cfg.HostTTL == 0 {
		cfg.HostTTL = 24 * time.Hour
	}
	// tmp holds what a pull, push or build needed while it ran (registry
	// auth files among them): whatever a stopped runner left there is stale.
	os.RemoveAll(filepath.Join(cfg.DataDir, "tmp"))
	for _, d := range []string{"runs", "snapshots", "tmp"} {
		if err := os.MkdirAll(filepath.Join(cfg.DataDir, d), 0o700); err != nil {
			return nil, err
		}
	}
	disk, err := newDiskScale(cfg.Disk, cfg.DiskHeadroom, cfg.DataDir, hoststat.ReadDisk)
	if err != nil {
		return nil, err
	}
	if disk.on {
		log.Info("disk", "fsCapacity", disk.fsCapacity, "headroom", disk.headroom, "capacity", cfg.Disk, "factor", disk.factor())
	}
	var guard *diskGuard
	if disk.on {
		if guard, err = newDiskGuard(log, cmp.Or(cfg.DiskLowFree, DefaultDiskLowFree), cmp.Or(cfg.DiskRecoverFree, DefaultDiskRecoverFree), disk.fsCapacity); err != nil {
			return nil, err
		}
		log.Info("disk guard", "lowFree", guard.lowFree, "recoverFree", guard.recovFree)
	}
	if _, err := os.Stat(cfg.Shim); err != nil {
		return nil, fmt.Errorf("shim binary: %w", err)
	}
	r := &Runner{
		cfg:        cfg,
		log:        log,
		pm:         podman.New(),
		placements: map[string]*placement{},
		subs:       map[string]context.CancelFunc{},
		control:    newSerialQueues(),
		streams:    streams{m: map[string]*stream{}},
		git:        gitws.New(cfg.DataDir),
		mem:        mem,
		disk:       disk,
		hbNow:      make(chan struct{}, 1),
	}
	if cfg.Cpuset {
		if r.hostCPUs, err = affinityCPUs(); err != nil {
			return nil, fmt.Errorf("--cpuset: %w", err)
		}
		log.Info("cpuset", "cpus", cpuList(r.hostCPUs))
	}
	if guard != nil {
		r.attachGuard(guard, func() (int64, error) {
			d, err := hoststat.ReadDisk(cfg.DataDir)
			return d.Free, err
		})
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return nil, fmt.Errorf("network boot identity: %w", err)
	}
	if err := r.restoreHostNetwork(strings.TrimSpace(string(boot))); err != nil {
		return nil, err
	}
	r.api = newAPI(cfg.URL, cfg.Token, cfg.Name)
	r.conn = newConn(r)
	r.uploads = newUploader(r)
	r.shimV = version.Version
	blocked, err := blockedForRuns(context.Background(), cfg.URL)
	if err != nil {
		return nil, err
	}
	fw, err := egress.New(blocked)
	if err != nil {
		return nil, err
	}
	r.egress = fw
	r.images = newImageUse(cfg.DataDir)
	// Best effort: an unreadable binary (permissions, a stripped
	// /proc/self/exe on some minimal containers) just means luxd never
	// drains this runner for being outdated.
	if exe, err := os.Executable(); err == nil {
		r.runnerSHA256 = sha256File(exe)
	}
	r.shimSHA256 = sha256File(cfg.Shim)
	r.shimSyncModes = shimKnowsSyncModes(cfg.Shim)
	r.shimReclaim = shimKnowsReclaim(cfg.Shim)
	r.shimOCIDefaults = shimKnowsOCIDefaults(cfg.Shim)
	r.shimRegistry = shimKnowsRegistry(cfg.Shim)
	return r, nil
}

// sha256File is path's content sha256, hex, or "" when it cannot be read.
func sha256File(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return ""
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (r *Runner) Run(ctx context.Context) error {
	if _, err := r.pm.Version(ctx); err != nil {
		return fmt.Errorf("podman is not usable: %w", err)
	}
	if r.cfg.Nested {
		for _, dev := range []string{"/dev/fuse", "/dev/net/tun"} {
			if _, err := os.Stat(dev); err != nil {
				return fmt.Errorf("--nested needs %s: %w", dev, err)
			}
		}
		host, err := r.hostSeccompProfile(ctx)
		if err != nil {
			return err
		}
		p, err := writeNestedSeccomp(r.cfg.DataDir, host)
		if err != nil {
			return err
		}
		r.nestedSeccomp = p
		r.nestedAppArmor = appArmorRestrictsUserns(appArmorSysctl)
	}
	r.readopt(ctx)
	r.egress.PruneCounters()
	// Before the first heartbeat: a restart under pressure must not report
	// none until the next sample round.
	r.startGuard(ctx)
	go r.uploads.loop(ctx)
	go r.heartbeatLoop(ctx)
	go r.usageLoop(ctx)
	go r.egress.Run(ctx)
	go r.gcLoop(ctx)
	if r.cfg.EC2IMDS != "" {
		go r.watchSpot(ctx, r.cfg.EC2IMDS)
	}
	r.conn.loop(ctx)
	// SIGTERM (a deploy): no container is left paused by a live export.
	r.endLiveExports(10 * time.Second)
	return nil
}

// capabilities are Hello's: sync modes only with a shim that has them, spot
// reclamation only with a shim that answers it (this runner enforces it),
// the registry proxy only with a shim that serves it, disk scaling only
// when it is on. Its disk guard always exempts non-preemptible placements.
func (r *Runner) capabilities() []string {
	caps := []string{proto.CapDiff, proto.CapGitCredentials, proto.CapProvisionalNet, proto.CapNonPreemptible, proto.CapRegistryMinted}
	if r.shimSyncModes {
		caps = append(caps, proto.CapSyncModes)
	}
	if r.shimReclaim {
		caps = append(caps, proto.CapSpotReclaim)
	}
	if r.shimRegistry {
		caps = append(caps, proto.CapRegistryProxy)
	}
	if r.disk.on {
		caps = append(caps, proto.CapDiskScale)
	}
	return caps
}

// capacity is Hello's: with disk scaling on, Disk is nominal and the
// headroom and filesystem capacity it scales by come with it.
func (r *Runner) capacity() proto.Capacity {
	c := proto.Capacity{CPUs: r.cfg.CPUs, Memory: r.cfg.Memory, Disk: r.cfg.Disk, Runs: r.cfg.MaxRuns}
	if r.disk.on {
		c.DiskHeadroom, c.FSCapacity = r.disk.headroom, r.disk.fsCapacity
	}
	return c
}

func (r *Runner) hello(ctx context.Context) proto.Hello {
	pv, _ := r.pm.Version(ctx)
	imgs, _ := r.pm.Images(ctx)
	h := proto.Hello{
		Name:            r.cfg.Name,
		ProviderID:      r.cfg.ProviderID,
		ProtocolVersion: proto.Version,
		RunnerVersion:   version.Version,
		ShimVersion:     r.shimV,
		PodmanVersion:   pv,
		Arch:            runtime.GOARCH,
		Labels:          r.cfg.Labels,
		Nested:          r.nestedSeccomp != "",
		Capacity:        r.capacity(),
		Images:          imgs,
		GitMirrors:      r.git.Mirrors(),
		LocalSnapshots:  r.localSnapshots(),
		RunnerSHA256:    r.runnerSHA256,
		ShimSHA256:      r.shimSHA256,
		Capabilities:    r.capabilities(),
	}
	r.mu.Lock()
	for _, p := range r.placements {
		if st := p.liveState(); st != "" {
			h.Live = append(h.Live, proto.LivePlacement{RunID: p.runID, Epoch: p.epoch, State: st})
		}
	}
	r.mu.Unlock()
	return h
}

// onWelcome reconciles with what luxd thinks runs here: anything else is
// stale (its Run moved on while this host was away) and is stopped.
func (r *Runner) onWelcome(ctx context.Context, w proto.Welcome) {
	if r.egress != nil {
		r.welcomeNetwork(w)
		// Replaced on every Welcome: a luxd that sends none (or an older
		// one) leaves the control plane fully blocked. A refused list
		// clears the exception; on an nft failure the previous list stays
		// until the next Welcome.
		changed, err := r.egress.SetControlPlanePorts(w.ControlPlanePorts)
		if err != nil {
			r.log.Warn("control-plane ports", "ports", w.ControlPlanePorts, "err", err)
			changed, err = r.egress.SetControlPlanePorts(nil)
			if err != nil {
				r.log.Error("control-plane ports: clearing failed, the previous list stays in force until the next Welcome",
					"ports", r.egress.ControlPlanePorts(), "err", err)
			}
		}
		if changed {
			r.log.Info("control-plane ports", "ports", r.egress.ControlPlanePorts())
		}
	}
	if w.LeaseSeconds > 0 {
		r.lease.Store(int64(w.LeaseSeconds * float64(time.Second)))
	}
	// A heartbeat at once renews every lease: the one due may have timed
	// out while luxd was away, and the next would wait a full interval,
	// past the lease of a placement last renewed before the outage. A
	// heartbeat still in flight keeps the kick, and the next follows it.
	r.kickHeartbeat()
	r.repeatRegistryAsks()
	want := map[string]int{}
	for _, l := range w.Live {
		want[l.RunID] = l.Epoch
	}
	r.mu.Lock()
	var stale []*placement
	for _, p := range r.placements {
		// A finishing placement luxd no longer lists was reported or lost
		// meanwhile (a lost one's next report is nacked stale): fencing it
		// here would skip the upload of a snapshot luxd recorded.
		if p.liveState() == "" || p.finishing() {
			continue
		}
		if e, ok := want[p.runID]; !ok || e != p.epoch {
			stale = append(stale, p)
		}
	}
	r.mu.Unlock()
	for _, p := range stale {
		r.log.Warn("stopping stale placement", "run", p.runID, "epoch", p.epoch)
		p.markStale()
		go p.kill(context.WithoutCancel(ctx))
	}
}

// holdAssignment waits while the file at path exists, checking every 100ms.
// It returns ctx's error if ctx ends first, even if the file is gone by then:
// a cancelled hold must not take the placement up.
func (r *Runner) holdAssignment(ctx context.Context, path string, a proto.Assign) error {
	logged := false
	for {
		if _, err := os.Stat(path); err != nil {
			return ctx.Err()
		}
		if !logged {
			r.log.Warn("holding assignment (test hold)", "run", a.RunID, "epoch", a.Epoch, "file", path)
			logged = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// noteUnknownEpoch appends "<runID> <epoch> <subID>" to <AssignHold>.unknown
// once an output subscription for an epoch this runner does not hold has
// been ended with no error. Test-only, with AssignHold: a test waits for
// the line before releasing the hold.
func (r *Runner) noteUnknownEpoch(runID string, epoch int, subID string) {
	f, err := os.OpenFile(r.cfg.AssignHold+".unknown", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		r.log.Warn("test hold: unknown-epoch marker", "err", err)
		return
	}
	defer f.Close()
	if _, err := fmt.Fprintf(f, "%s %d %s\n", runID, epoch, subID); err != nil {
		r.log.Warn("test hold: unknown-epoch marker", "err", err)
	}
}

// handleControl handles one durable message from luxd. Idempotent. It
// returns false for a message to leave unacked, so that luxd redelivers it.
func (r *Runner) handleControl(ctx context.Context, f proto.Frame) bool {
	switch f.Type {
	case proto.MsgAssign:
		var a proto.Assign
		if err := json.Unmarshal(f.Data, &a); err != nil {
			r.log.Error("bad assign", "err", err)
			return true
		}
		if path := r.cfg.AssignHold; path != "" {
			if err := r.holdAssignment(ctx, path, a); err != nil {
				r.log.Warn("held assignment abandoned", "run", a.RunID, "epoch", a.Epoch, "err", err)
				return false
			}
		}
		r.assign(ctx, a)
	case proto.MsgStop, proto.MsgTerminate:
		var s proto.StopRequest
		_ = json.Unmarshal(f.Data, &s)
		if p := r.placement(f.RunID, f.Epoch); p != nil {
			p.requestStop(ctx, s.Reason)
		}
	case proto.MsgInput:
		var in proto.Input
		_ = json.Unmarshal(f.Data, &in)
		if p := r.placement(f.RunID, f.Epoch); p != nil {
			p.input(ctx, in)
		}
	case proto.MsgInterrupt:
		if p := r.placement(f.RunID, f.Epoch); p != nil {
			p.interrupt(ctx)
		}
	case proto.MsgServers:
		var sv proto.Servers
		if err := json.Unmarshal(f.Data, &sv); err != nil {
			r.log.Error("bad servers", "err", err)
			return true
		}
		if p := r.placement(f.RunID, f.Epoch); p != nil {
			p.setServers(ctx, sv)
		}
	case proto.MsgSync:
		if p := r.placement(f.RunID, f.Epoch); p != nil {
			var req proto.Sync
			_ = json.Unmarshal(f.Data, &req)
			// Rotated here, in the Run's control order, so the newest
			// request's credentials are the ones kept.
			p.rotateGitCreds(req.Credentials)
			// Off the control queue, like a push: fetching can take a while.
			go p.syncRunning(context.WithoutCancel(ctx), req)
		}
	case "checkpoint":
		if p := r.placement(f.RunID, f.Epoch); p != nil {
			go p.checkpointRunning(context.WithoutCancel(ctx))
		}
	case proto.MsgPush:
		if p := r.placement(f.RunID, f.Epoch); p != nil {
			var req proto.Push
			_ = json.Unmarshal(f.Data, &req)
			p.rotateGitCreds(req.Credentials)
			// Not in the control queue: a push can take minutes, and a stop
			// behind it must not wait.
			go p.push(context.WithoutCancel(ctx), req)
		}
	case proto.MsgSnapshotDiscard:
		var d struct {
			RunID       string `json:"runId"`
			BeforeEpoch int    `json:"beforeEpoch"`
		}
		_ = json.Unmarshal(f.Data, &d)
		r.discard(ctx, d.RunID, d.BeforeEpoch)
	case proto.MsgDrain:
		// luxd stops this host's Runs itself; nothing to do locally.
	case proto.MsgExit:
		var e proto.ExitHost
		_ = json.Unmarshal(f.Data, &e)
		if !r.shouldExit(ctx, e) {
			return true
		}
		r.log.Warn("luxd asked this host to exit", "reason", e.Reason, "code", e.Code)
		// Exit after the ack for this message has gone out (handleControl
		// returns to its caller, which sends it next), not from here: never
		// in place of the running binary. The unit's Restart=always starts
		// a fresh process, whose ExecStartPre re-downloads first.
		go func() {
			time.Sleep(2 * time.Second)
			os.Exit(e.Code)
		}()
	default:
		r.log.Warn("unknown control message", "type", f.Type)
	}
	return true
}

func (r *Runner) placement(runID string, epoch int) *placement {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.placements[runID]
	if p == nil || (epoch != 0 && p.epoch != epoch) {
		return nil
	}
	return p
}

func (r *Runner) assign(ctx context.Context, a proto.Assign) {
	r.mu.Lock()
	old := r.placements[a.RunID]
	if old != nil && old.epoch == a.Epoch {
		r.mu.Unlock()
		return // redelivered
	}
	if old != nil && old.epoch > a.Epoch {
		r.mu.Unlock()
		r.log.Warn("ignoring assign for an older epoch", "run", a.RunID, "epoch", a.Epoch, "have", old.epoch)
		return
	}
	p := newPlacement(r, a, old)
	r.placements[a.RunID] = p
	r.mu.Unlock()
	r.diskChanged()
	if old != nil {
		// p touches nothing of the Run's until old is done (waitPrevious).
		// An old one whose workload may still run is one luxd gave up on:
		// fenced and killed. A finishing one is not fenced, as in
		// onWelcome: a snapshot luxd acked is the Run's and must upload.
		// One still exporting has sent no snapshot.done, which luxd would
		// refuse (it assigns over a placement only once lost) or already
		// holds (a re-export after a restart): the export is abandoned. A
		// later stale nack still fences it.
		if old.liveState() != "" && !old.finishing() {
			old.markStale()
			old.kill(ctx)
		} else {
			old.abandonSnapshot()
		}
	}
	go p.run(context.WithoutCancel(ctx))
	if r.evictBy.Load() != nil {
		// Placed here while the drain was being decided: luxd preempts it.
		go r.reportEvicting(context.WithoutCancel(ctx))
	}
}

// handleLive handles non-durable frames: output subscriptions, streams.
func (r *Runner) handleLive(ctx context.Context, f proto.Frame) {
	switch f.Type {
	case proto.MsgOutputSubscribe:
		var s proto.OutputSubscribe
		_ = json.Unmarshal(f.Data, &s)
		sctx, cancel := context.WithCancel(ctx)
		r.mu.Lock()
		r.subs[s.SubID] = cancel
		r.mu.Unlock()
		defer func() {
			cancel()
			r.mu.Lock()
			delete(r.subs, s.SubID)
			r.mu.Unlock()
		}()
		err := r.streamOutput(sctx, f.RunID, f.Epoch, s)
		end := proto.OutputEnd{SubID: s.SubID}
		if err != nil && sctx.Err() == nil {
			end.Error = err.Error()
		}
		if sctx.Err() == nil {
			sendErr := r.conn.Send(ctx, proto.Frame{Type: proto.MsgOutputEnd, RunID: f.RunID, Epoch: f.Epoch, Data: proto.Marshal(end)})
			if r.cfg.AssignHold != "" && err == nil && sendErr == nil && r.placement(f.RunID, f.Epoch) == nil {
				r.noteUnknownEpoch(f.RunID, f.Epoch, s.SubID)
			}
		}
	case proto.MsgOutputCancel:
		var s proto.OutputSubscribe
		_ = json.Unmarshal(f.Data, &s)
		r.mu.Lock()
		if c := r.subs[s.SubID]; c != nil {
			c()
		}
		r.mu.Unlock()
	}
}

// heartbeatEvery is a third of luxd's host lease (30s until its Welcome
// says), at least a second.
func (r *Runner) heartbeatEvery() time.Duration {
	lease := time.Duration(r.lease.Load())
	if lease <= 0 {
		lease = 30 * time.Second
	}
	return max(lease/3, time.Second)
}

func (r *Runner) heartbeatLoop(ctx context.Context) {
	for {
		// The interval is re-read every second: the first wait starts before
		// luxd's Welcome says the lease, and must not outlast a shorter one.
		// A kick (kickHeartbeat) ends the wait at once.
	wait:
		for start := time.Now(); ; {
			left := time.Until(start.Add(r.heartbeatEvery()))
			if left <= 0 {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-r.hbNow:
				break wait
			case <-time.After(min(left, time.Second)):
			}
		}
		r.sendHeartbeat(ctx)
	}
}

// hostUsage is a heartbeat's usage from hu, with the disk scaling's
// filesystem capacity and headroom, and the guard's pressure, when it is on.
func (r *Runner) hostUsage(hu podman.HostUsage) *proto.HostUsage {
	u := &proto.HostUsage{CPUSeconds: hu.CPUSeconds, MemoryBytes: hu.MemoryBytes, DiskBytes: hu.DiskBytes}
	r.netMu.Lock()
	u.Net = r.hostNet.value()
	r.netMu.Unlock()
	if hu.DiskOK {
		u.FSFreeBytes = &hu.DiskFree
	}
	if r.disk.on {
		u.FSCapacityBytes, u.DiskHeadroomBytes = &r.disk.fsCapacity, &r.disk.headroom
	}
	u.DiskPressure = r.guard.state()
	return u
}

func (r *Runner) livePlacements() []*placement {
	r.mu.Lock()
	defer r.mu.Unlock()
	ps := make([]*placement, 0, len(r.placements))
	for _, p := range r.placements {
		if p.liveState() != "" {
			ps = append(ps, p)
		}
	}
	return ps
}

// binariesMatchManifest reports whether luxd's current manifest lists this
// arch with exactly this runner's shas. An unreachable luxd or a missing
// arch never matches.
func (r *Runner) binariesMatchManifest(ctx context.Context) bool {
	var manifest map[string]map[string]string
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := r.api.getJSON(ctx, "/runner/v1/bin/manifest", &manifest); err != nil {
		return false
	}
	have := manifest["linux-"+runtime.GOARCH]
	return have["lux-runner"] != "" && have["lux-runner"] == r.runnerSHA256 &&
		have["lux-shim"] != "" && have["lux-shim"] == r.shimSHA256
}

// shouldExit reports whether a MsgExit is still actionable: a redelivered
// exit can arrive after this host took new work or already caught up.
func (r *Runner) shouldExit(ctx context.Context, e proto.ExitHost) bool {
	if live := r.livePlacements(); len(live) > 0 {
		r.log.Warn("ignoring exit: this host holds live placements", "reason", e.Reason, "code", e.Code, "placements", len(live))
		return false
	}
	if r.binariesMatchManifest(ctx) {
		r.log.Warn("ignoring exit: this host's binaries already match luxd's manifest", "reason", e.Reason, "code", e.Code)
		return false
	}
	return true
}

// usageLoop samples disk and network use of live placements, in parallel,
// on a slower schedule than heartbeats: it walks volumes and forks podman.
// It is also how the disk limit is enforced: the grace is counted in
// samples, so a Run is stopped between its diskGrace and diskGrace plus one
// interval from the first sample over, having written up to that long's
// worth past its limit. After each round the low-free-space guard, if on,
// reclaims and stops against those samples (its watch of the filesystem
// runs on its own ticker, startGuard).
func (r *Runner) usageLoop(ctx context.Context) {
	t := time.NewTicker(r.cfg.UsageEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		r.sampleNetwork()
		var wg sync.WaitGroup
		for _, p := range r.livePlacements() {
			// A finishing one was sampled by finish, and its volumes are
			// being exported.
			if p.finishing() {
				continue
			}
			// Bounded only against a hung podman (sampleBound): a long walk
			// must conclude, or a large tree is never measured.
			wg.Go(func() {
				sctx, cancel := context.WithTimeout(ctx, sampleBound(r.cfg.UsageEvery))
				defer cancel()
				p.sampleSlow(sctx)
			})
		}
		wg.Wait()
		r.guardPass(ctx)
	}
}

// sampleBound cuts off one placement's disk sample. Admissions are blocked
// on the guard's own ticker, so a round may take longer than every.
func sampleBound(every time.Duration) time.Duration {
	return max(4*every, 2*time.Minute)
}

// localSnapshots lists Runs whose state volumes are on this host.
func (r *Runner) localSnapshots() []proto.LocalSnapshot {
	var out []proto.LocalSnapshot
	entries, _ := os.ReadDir(filepath.Join(r.cfg.DataDir, "runs"))
	for _, e := range entries {
		st, err := readRunState(r.runDir(e.Name()))
		if err != nil || st.VolumesSnapshot == "" {
			continue
		}
		out = append(out, proto.LocalSnapshot{RunID: e.Name(), Epoch: st.VolumesEpoch})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RunID < out[j].RunID })
	return out
}

func (r *Runner) runDir(runID string) string { return filepath.Join(r.cfg.DataDir, "runs", runID) }

func memTotal() int64 {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "MemTotal:"); ok {
			kb, _ := strconv.ParseInt(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), "kB")), 10, 64)
			return kb * 1024
		}
	}
	return 0
}
