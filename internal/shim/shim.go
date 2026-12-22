// Package shim is lux-shim: PID 1 in every container.
//
// It is the only process inside the container that knows about lux. It
// runs the init script and the workload, captures output (redacted) into
// the placement's output file, runs the adapter that speaks the workload's
// protocol, accepts input and stop requests from the runner over a Unix
// socket, reaps zombies, and reports how the workload exited. It never
// talks to the network.
package shim

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"

	"github.com/marcioapm/lux/internal/adapter"
	"github.com/marcioapm/lux/internal/passwd"
	"github.com/marcioapm/lux/internal/proto"
	"github.com/marcioapm/lux/internal/spec"
)

type Shim struct {
	cfg     proto.ShimConfig
	out     *Output
	red     *Redactor
	adapter adapter.Adapter
	user    *userInfo

	mu      sync.Mutex
	started bool
	startCh chan proto.ShimMsg
	// syncCh: the runner's ShimSync, the retry of a sync before init.
	syncCh    chan *proto.SyncArgs
	delivered map[string]bool
	// inputPhases: what has been recorded of each input, by request id
	// (sink.advance).
	inputPhases map[string]uint8
	// inputMeta: each input's attachments, for its records, until its
	// last record is written.
	inputMeta map[string][]spec.AttachmentMeta
	stopping  bool
	stopWhy   string
	// reclaimed: a spot reclamation arrived; no workload starts after it.
	// reclaimBy: its earliest kill instant.
	reclaimed bool
	reclaimBy time.Time
	// hookPgid is a running beforeStop's process group; hookBy is its
	// deadline, set before the hook starts and only moved earlier by a
	// shorter stop. hookDone closes when it has ended.
	hookPgid  int
	hookBy    time.Time
	hookMoved chan struct{}
	hookDone  chan struct{}
	proc      *adapter.Process
	workPid   int
	exitCh    chan syscall.WaitStatus
	initPid   int
	initCh    chan syscall.WaitStatus
	pending   []proto.Input
	// env is the workload's environment, for exec.
	env []string
	// ending: the workload has exited and the shim is finishing; no
	// beforeStop may start from here. Kept apart from env, which stays
	// the workload's environment until the shim is done.
	ending bool
	// term is the workload's terminal, when it has one (workload.tty).
	term *terminal
	// streams: exec'd processes, by pid, whose exits the reaper reports.
	streams map[int]chan syscall.WaitStatus
	// groups: process groups (by their leader's pid) the reaper kills as
	// their leader exits, before reaping it (servers' groups).
	groups map[int]bool
	// srv: the Run's servers' processes (servers.go).
	srv servers
	// workCgroup is workload/main when the Run's cgroup is delegated
	// (cgroup.go): tenant processes start in it. nil: they start beside
	// the shim.
	workCgroup *os.File
	// oomStop ends the OOM-kill watcher after a last poll (startOOMWatch).
	oomStop func()
	// runDir holds the runner's socket, the output and the exit record:
	// proto.ShimRunDir, but in tests.
	runDir string
	// registry is the registry proxy; nil without cfg.RegistryProxy. It
	// listens on registryAddr and registrySocket (startRegistry).
	registry                     *registryProxy
	registryAddr, registrySocket string
}

func newShim(cfg proto.ShimConfig) *Shim {
	s := &Shim{
		cfg:       cfg,
		red:       NewRedactor(nil),
		startCh:   make(chan proto.ShimMsg, 1),
		syncCh:    make(chan *proto.SyncArgs, 1),
		delivered: map[string]bool{},
		streams:   map[int]chan syscall.WaitStatus{},
		groups:    map[int]bool{},
		exitCh:    make(chan syscall.WaitStatus, 1),
		initCh:    make(chan syscall.WaitStatus, 1),
		srv:       servers{procs: map[string]*serverProc{}, started: map[string]int64{}, stopping: map[string]*serverProc{}},
		runDir:    proto.ShimRunDir,

		registryAddr: fmt.Sprintf("127.0.0.1:%d", spec.RegistryProxyPort),
		// No service's socket: a service's name cannot start with a dot.
		registrySocket: filepath.Join(proto.ShimServicesDir, ".registry.sock"),
	}
	if cfg.RegistryProxy {
		s.registry = newRegistryProxy(s.red)
		s.registry.onUnauthorized = s.registryRefused
	}
	return s
}

// Main is the shim's entry point. It returns the process exit code.
func Main() int {
	cfgBytes, err := os.ReadFile(proto.ShimConfigFile)
	if err != nil {
		fmt.Fprintln(os.Stderr, "lux-shim: no config:", err)
		return 125
	}
	var cfg proto.ShimConfig
	if err := json.Unmarshal(cfgBytes, &cfg); err != nil {
		fmt.Fprintln(os.Stderr, "lux-shim: bad config:", err)
		return 125
	}
	// Not dumpable: its memory and /proc entries (which will hold service
	// credentials) are root's and closed to ptrace, so a workload without
	// CAP_SYS_PTRACE cannot read them, even as container root.
	if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
		fmt.Fprintln(os.Stderr, "lux-shim: PR_SET_DUMPABLE:", err)
		return 125
	}
	return newShim(cfg).run()
}

func (s *Shim) run() int {
	out, err := OpenOutput(filepath.Join(s.runDir, proto.OutputFile(s.cfg.Epoch)), s.red)
	if err != nil {
		fmt.Fprintln(os.Stderr, "lux-shim: output:", err)
		return 125
	}
	s.out = out
	// Before the reaper: delegating waits for a probe process of its own.
	s.setupCgroups(cgroupRoot, probeCloneInto)

	// PID 1 must reap: orphans reparent to us.
	go s.reap(nil)
	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		for range sigs {
			s.stop("signal", 0)
		}
	}()

	ln, err := s.listen()
	if err != nil {
		return s.fail("start-failed", "socket: "+err.Error())
	}
	go s.serve(ln)

	// Wait for the runner's start (it carries the secret values).
	var start proto.ShimMsg
	select {
	case start = <-s.startCh:
	case <-time.After(10 * time.Minute):
		return s.fail("start-failed", "no start from the runner within 10 minutes")
	}
	if s.isStopping() {
		return s.finish(proto.ExitInfo{ExitCode: 0, Reason: "stopped", Message: "stopped before start"})
	}
	s.red.Set(start.Secrets)
	// Before any goroutine but this one reads cfg.MCP.
	s.cfg.ResolveMCP(start.Secrets)

	user, err := lookupUser(s.cfg.User)
	if err != nil {
		return s.fail("start-failed", err.Error())
	}
	s.resolveGroups(user)
	s.user = user // only this goroutine reads it before env is published
	env := s.environment(start.Secrets)
	// Before env is published: from then on an exec could take the port.
	registryErr := s.startRegistry()
	// Exec reads s.env, under the lock, as its sign that the workload's
	// user and environment are ready.
	s.mu.Lock()
	s.env = env
	s.mu.Unlock()
	if registryErr != nil {
		return s.fail("start-failed", registryErr.Error())
	}
	s.prepareVolumes()
	if err := s.startPublish(); err != nil {
		s.out.Event(proto.EvWarning, map[string]any{"message": "lux-shim publish: " + err.Error()})
	}
	if err := s.prepareInputs(); err != nil {
		s.out.Event(proto.EvWarning, map[string]any{"message": "$LUX_INPUTS: " + err.Error()})
	}
	if err := s.serveServices(start.Secrets); err != nil {
		return s.fail("start-failed", err.Error())
	}
	ad, err := adapter.New(s.cfg.Adapter)
	if err != nil {
		return s.fail("start-failed", err.Error())
	}
	if err := s.writeSecretFiles(start.Secrets, ad); err != nil {
		return s.fail("start-failed", "secrets: "+err.Error())
	}

	if s.cfg.Sync != nil {
		s.syncBeforeInit(env)
	}
	if strings.TrimSpace(s.cfg.Init) != "" {
		code, err := s.runInit(env)
		if err != nil || code != 0 {
			msg := fmt.Sprintf("init script exited with %d", code)
			if err != nil {
				msg = "init script: " + err.Error()
			}
			return s.finish(proto.ExitInfo{ExitCode: max(code, 1), Reason: "init-failed", Message: msg})
		}
	}
	if s.isStopping() {
		return s.finish(proto.ExitInfo{ExitCode: 0, Reason: "stopped", Message: "stopped during init"})
	}
	// The Run's servers start once init has set things up, beside the
	// workload.
	s.serversReady()

	s.adapter = ad
	adCfg := s.adapterConfig()
	argv, workloadEnv, err := workloadCommand(ad, adCfg, env)
	if err != nil {
		return s.fail("start-failed", err.Error())
	}
	proc, err := s.startWorkload(argv, workloadEnv)
	if errors.Is(err, errReclaimed) {
		return s.finish(proto.ExitInfo{ExitCode: 0, Reason: "stopped", Message: "reclaimed before the workload started"})
	}
	if err != nil {
		return s.fail("start-failed", err.Error())
	}
	s.out.Event(proto.EvWorkload, map[string]any{"phase": "start", "pid": proc.Cmd.Process.Pid, "command": argv})

	adDone := make(chan struct{})
	// The adapter's copy of the config is its argument, not a captured
	// variable: the prompt's images are released once the adapter is done
	// with them.
	go s.runAdapter(ad, proc, adCfg, adDone)
	adCfg = proto.ShimConfig{}
	// Inputs that arrived before the workload started, then the resume
	// input from the start message.
	s.mu.Lock()
	queued := s.pending
	s.pending = nil
	s.mu.Unlock()
	if start.Input != nil {
		queued = append([]proto.Input{*start.Input}, queued...)
	}
	for _, in := range queued {
		s.deliver(in)
	}

	ws := <-s.exitCh
	// The workload's group may have children still holding the pipes.
	_ = syscall.Kill(-proc.Cmd.Process.Pid, syscall.SIGKILL)
	select {
	case <-adDone:
	case <-time.After(5 * time.Second):
	}
	// A workload that ends on its own while a beforeStop runs must not take
	// the container, and the hook, with it: wait for the hook, which keeps
	// its own deadline.
	s.mu.Lock()
	hook := s.hookDone
	s.ending = true
	s.mu.Unlock()
	if hook != nil {
		<-hook
	}
	info := proto.ExitInfo{ExitCode: exitCode(ws), Reason: "exited"}
	if ws.Signaled() {
		info.Signal = ws.Signal().String()
	}
	if s.isStopping() {
		info.Reason = "stopped"
		info.Message = s.stopWhy
	}
	return s.finish(info)
}

// adapterConfig is the config the adapter starts with: on a first
// placement, the prompt's images written to $LUX_INPUTS/prompt and passed
// on. The shim's own config keeps none of their bytes.
func (s *Shim) adapterConfig() proto.ShimConfig {
	cfg := s.cfg
	s.cfg.PromptAttachments = nil
	if cfg.AgentResume() {
		cfg.PromptAttachments = nil
	} else if len(cfg.PromptAttachments) > 0 {
		cfg.PromptAttachments = s.inputAttachments(proto.Input{RequestID: "prompt", Attachments: cfg.PromptAttachments})
	}
	return cfg
}

func (s *Shim) runAdapter(ad adapter.Adapter, proc *adapter.Process, cfg proto.ShimConfig, done chan<- struct{}) {
	defer close(done)
	if err := ad.Run(context.Background(), proc, cfg, &sink{s}); err != nil {
		s.out.Event(proto.EvWarning, map[string]any{"message": "adapter: " + err.Error()})
	}
}

func (s *Shim) fail(reason, msg string) int {
	fmt.Fprintln(os.Stderr, "lux-shim:", msg)
	s.out.Event(proto.EvWarning, map[string]any{"message": msg})
	return s.finish(proto.ExitInfo{ExitCode: 125, Reason: reason, Message: msg})
}

func (s *Shim) finish(info proto.ExitInfo) int {
	s.stageCheckpoints()
	// Close first: it records what was still held.
	s.closeOutput()
	info.LastSeq = s.out.Seq()
	info.MemoryOOM = s.placementMemoryOOM(cgroupRoot)
	b, _ := json.Marshal(info)
	path := filepath.Join(s.runDir, proto.ExitFile(s.cfg.Epoch))
	_ = os.WriteFile(path+".tmp", b, 0o644)
	_ = os.Rename(path+".tmp", path)
	os.Remove(s.socket())
	os.Remove(filepath.Join(s.runDir, filepath.Base(proto.ShimPublishSocket)))
	return info.ExitCode
}

func (s *Shim) isStopping() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopping
}

// reap collects every child: the workload and init script, whose status
// is handed on, and orphans, which are just reaped. Each exited child is
// looked at before it is reaped (waitid WNOWAIT): a group that dies with
// its leader (a server's) is killed while the leader, a zombie, still
// holds its pid, so the kill cannot reach another group that reused it.
//
// done, when closed, ends it (tests start one per Shim they build; the
// shim itself reaps until it exits).
func (s *Shim) reap(done <-chan struct{}) {
	sigchld := make(chan os.Signal, 16)
	signal.Notify(sigchld, syscall.SIGCHLD)
	defer signal.Stop(sigchld)
	for {
		select {
		case <-done:
			return
		case <-sigchld:
		}
		for {
			pid := exitedChild()
			if pid <= 0 {
				break
			}
			var ws syscall.WaitStatus
			s.mu.Lock()
			if s.groups[pid] {
				_ = syscall.Kill(-pid, syscall.SIGKILL)
				delete(s.groups, pid)
			}
			got, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
			work, init := s.workPid, s.initPid
			stream := s.streams[pid]
			delete(s.streams, pid)
			s.mu.Unlock()
			if got != pid || err != nil {
				break
			}
			switch pid {
			case work:
				s.exitCh <- ws
			case init:
				s.initCh <- ws
			default:
				if stream != nil {
					stream <- ws
				}
			}
		}
	}
}

// exitedChild is a child that has exited and is not reaped yet (0 if
// none), left unreaped.
func exitedChild() int {
	var info unix.Siginfo
	if err := unix.Waitid(unix.P_ALL, 0, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, nil); err != nil {
		return 0
	}
	// si_pid: the first field of the union after si_signo, si_errno and
	// si_code, which is pointer-aligned.
	align := unsafe.Alignof(uintptr(0))
	off := (3*unsafe.Sizeof(int32(0)) + align - 1) &^ (align - 1)
	b := unsafe.Slice((*byte)(unsafe.Pointer(&info)), unsafe.Sizeof(info))
	return int(int32(binary.NativeEndian.Uint32(b[off:])))
}

// killGroup signals a server's process group, only while its leader is
// not reaped: after, its pgid may be another's.
func (s *Shim) killGroup(pgid int, sig syscall.Signal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.groups[pgid] {
		_ = syscall.Kill(-pgid, sig)
	}
}

// socket is where the runner connects: proto.ShimSocket.
func (s *Shim) socket() string { return filepath.Join(s.runDir, filepath.Base(proto.ShimSocket)) }

func (s *Shim) listen() (net.Listener, error) {
	os.Remove(s.socket())
	ln, err := net.Listen("unix", s.socket())
	if err != nil {
		return nil, err
	}
	// Only root in the container (the shim, and the runner through the
	// idmapped mount) may connect; the workload runs as another user.
	_ = os.Chmod(s.socket(), 0o600)
	return ln, nil
}

// serve handles runner connections. A runner that restarts reconnects;
// several connections may come and go over the container's life.
func (s *Shim) serve(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go s.handleConn(c)
	}
}

func (s *Shim) handleConn(c net.Conn) {
	defer c.Close()
	sc := bufio.NewScanner(c)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	enc := json.NewEncoder(c)
	for sc.Scan() {
		var m proto.ShimMsg
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			enc.Encode(proto.ShimMsg{Type: "error", Error: "bad message"})
			continue
		}
		reply := proto.ShimMsg{Type: m.Type, OK: true}
		switch m.Type {
		case proto.ShimPing:
		case proto.ShimStart:
			s.mu.Lock()
			first := !s.started
			s.started = true
			s.mu.Unlock()
			if first {
				s.startCh <- m
			}
		case proto.ShimInput:
			if m.Input != nil {
				s.deliver(*m.Input)
			}
		case proto.ShimInterrupt:
			s.mu.Lock()
			ad := s.adapter
			s.mu.Unlock()
			if ad != nil {
				if err := ad.Interrupt(); err != nil {
					reply.OK, reply.Error = false, err.Error()
				}
			}
		case proto.ShimStop:
			if m.KillAtUnixMs > 0 {
				s.reclaim(time.UnixMilli(m.KillAtUnixMs))
				break
			}
			s.stop(m.Reason, time.Duration(m.GraceSec*float64(time.Second)))
		case proto.ShimServers:
			s.setServers(m.Servers)
		case proto.ShimSync:
			select {
			case s.syncCh <- m.Sync:
			default:
			}
		case proto.ShimRegistry:
			if err := s.setRegistryScope(m.Registry); err != nil {
				reply.OK, reply.Error = false, err.Error()
			}
		case proto.ShimStream:
			// The connection is the stream's from now on.
			if m.Stream != nil {
				s.handleStream(sc, enc, *m.Stream)
			}
			return
		default:
			reply.OK, reply.Error = false, "unknown message "+m.Type
		}
		if err := enc.Encode(reply); err != nil {
			return
		}
	}
}

// deliver hands input to the adapter once per request id: the runner
// redelivers after reconnecting.
func (s *Shim) deliver(in proto.Input) {
	s.mu.Lock()
	if in.RequestID != "" && s.delivered[in.RequestID] {
		s.mu.Unlock()
		return
	}
	ad := s.adapter
	if ad == nil || s.proc == nil {
		s.pending = append(s.pending, in)
		s.mu.Unlock()
		return
	}
	if in.RequestID != "" {
		s.delivered[in.RequestID] = true
	}
	s.mu.Unlock()
	in.Attachments = s.inputAttachments(in)
	ad.Deliver(in)
}

// inputAttachments writes an input's images to $LUX_INPUTS before the
// adapter has it, and keeps their metadata for its records. They are
// returned with their paths; when they cannot be written, without (a
// lux.warning says why), and the agent still gets them inline.
func (s *Shim) inputAttachments(in proto.Input) []spec.Attachment {
	if len(in.Attachments) == 0 {
		return in.Attachments
	}
	written, meta, err := s.writeInputs(in.RequestID, in.Attachments)
	if err != nil {
		s.rememberAttachments(in.RequestID, spec.AttachmentsMeta(in.Attachments))
		s.out.Event(proto.EvWarning, map[string]any{"message": fmt.Sprintf("input %s: writing its images to $LUX_INPUTS: %v", in.RequestID, err)})
		return in.Attachments
	}
	s.rememberAttachments(in.RequestID, meta)
	return written
}

// stop winds the workload down: the adapter's graceful stop, then SIGKILL
// to its whole process group after the grace period, or after shorter when
// set (the host is being taken away).
func (s *Shim) stop(reason string, shorter time.Duration) {
	grace := s.grace()
	// The runner sends the grace it has; only one shorter than the spec's
	// means the host is going.
	cut := shorter > 0 && shorter < grace
	if shorter > 0 {
		grace = min(grace, shorter)
	}
	deadline := time.Now().Add(grace)
	s.mu.Lock()
	ad, proc, initPid := s.adapter, s.proc, s.initPid
	if s.stopping {
		// A later preemption may arrive before the hook has even started.
		// Move its deadline in under the same lock that registered the hook.
		if cut && s.hookDone != nil {
			if by := time.Now().Add(grace / 2); by.Before(s.hookBy) {
				s.hookBy = by
				select {
				case s.hookMoved <- struct{}{}:
				default:
				}
			}
		}
		s.mu.Unlock()
		if shorter > 0 && proc != nil {
			time.AfterFunc(grace, func() { _ = syscall.Kill(-proc.Cmd.Process.Pid, syscall.SIGKILL) })
		}
		return
	}
	s.stopping = true
	s.stopWhy = reason
	// Registered with the stop, under the same lock, so run() waits for
	// it. A workload that already exited is ending and has no hook.
	env := s.env
	hook := len(s.cfg.BeforeStop) > 0 && env != nil && !s.ending && proc != nil
	var done chan struct{}
	if hook {
		limit := secs(s.cfg.BeforeStopTimeoutSec)
		if cut {
			limit = min(limit, grace/2)
		}
		done = make(chan struct{})
		s.hookDone = done
		s.hookBy = time.Now().Add(limit)
		s.hookMoved = make(chan struct{}, 1)
	}
	s.mu.Unlock()
	s.out.Event(proto.EvStop, map[string]any{"reason": reason})

	// The hook's time comes out of the grace, never adds to it. It runs
	// off the runner's connection so a preemption can cut it short.
	if !hook {
		s.signal(initPid, ad, proc, deadline)
		return
	}
	go func() {
		defer close(done)
		s.beforeStop(env)
		s.signal(initPid, ad, proc, deadline)
	}()
}

// Capabilities prints the shim features the runner probes for
// (proto.ShimCapabilitiesCmd).
func Capabilities(w io.Writer) int {
	if err := json.NewEncoder(w).Encode([]string{proto.ShimCapReclaim, proto.ShimCapOCIDefaults, proto.ShimCapRegistry}); err != nil {
		return 1
	}
	return 0
}

// stopSpotReclaim is the stop reason a reclamation records and reports.
const stopSpotReclaim = "spot-reclaim"

// reclaim ends a spot placement: SIGTERM to the workload's process groups
// at once, with no beforeStop hook and no grace, and SIGKILL at killAt.
// A repeated notice re-sends SIGTERM but never moves killAt later. A
// beforeStop hook an earlier ordinary stop started is signalled with them.
func (s *Shim) reclaim(killAt time.Time) {
	s.mu.Lock()
	first := !s.stopping
	s.stopping, s.reclaimed = true, true
	if first {
		s.stopWhy = stopSpotReclaim
	}
	if !s.reclaimBy.IsZero() && s.reclaimBy.Before(killAt) {
		killAt = s.reclaimBy
	}
	s.reclaimBy = killAt
	initPid, proc, hook := s.initPid, s.proc, s.hookPgid
	s.mu.Unlock()
	if first {
		s.out.Event(proto.EvStop, map[string]any{"reason": stopSpotReclaim})
	}
	var groups []int
	for _, g := range []int{initPid, hook} {
		if g > 0 {
			groups = append(groups, g)
		}
	}
	if proc != nil && proc.Cmd.Process != nil {
		groups = append(groups, proc.Cmd.Process.Pid)
	}
	reclaimSignals(groups, killAt, time.Now(), func(pid int, sig syscall.Signal) { _ = syscall.Kill(-pid, sig) }, time.AfterFunc)
	select {
	case s.startCh <- proto.ShimMsg{Type: proto.ShimStart}:
	default:
	}
}

// reclaimSignals sends SIGTERM to every group now and schedules SIGKILL at
// killAt (at once when it has passed).
func reclaimSignals(groups []int, killAt, now time.Time, kill func(int, syscall.Signal), after func(time.Duration, func()) *time.Timer) {
	for _, g := range groups {
		kill(g, syscall.SIGTERM)
	}
	after(max(0, killAt.Sub(now)), func() {
		for _, g := range groups {
			kill(g, syscall.SIGKILL)
		}
	})
}

// signal tells the workload to stop, and kills its group at deadline.
func (s *Shim) signal(initPid int, ad adapter.Adapter, proc *adapter.Process, deadline time.Time) {
	if initPid > 0 {
		_ = syscall.Kill(-initPid, syscall.SIGTERM)
	}
	if ad != nil && proc != nil {
		if err := ad.Stop(); err != nil {
			s.out.Event(proto.EvWarning, map[string]any{"message": "graceful stop: " + err.Error()})
		}
		time.AfterFunc(max(time.Until(deadline), time.Second), func() {
			_ = syscall.Kill(-proc.Cmd.Process.Pid, syscall.SIGKILL)
		})
	}
	// Not started yet: unblock the wait for start.
	select {
	case s.startCh <- proto.ShimMsg{Type: proto.ShimStart}:
	default:
	}
}

// grace is the workload's graceful stop, as the spec set it (Normalize
// always sets one).
func (s *Shim) grace() time.Duration { return secs(s.cfg.GraceSec) }

func secs(v float64) time.Duration { return time.Duration(v * float64(time.Second)) }

// beforeStop runs the spec's beforeStop command once, as the workload user
// with its environment, its output the Run's. The deadline was registered
// before starting the goroutine and a later stop may only move it earlier.
// A reclamation before the hook starts means it never does; after, it
// signals the hook's group (hookPgid).
func (s *Shim) beforeStop(env []string) {
	s.out.Event(proto.EvBeforeStop, map[string]any{"phase": "start"})
	cmd := s.command(s.cfg.BeforeStop, env)
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	// Under the lock reclaim reads hookPgid with: either it signals the
	// hook's group, or the hook never starts.
	exited, err := s.startTracked(func() error {
		if s.reclaimed {
			return errReclaimed
		}
		if err := cmd.Start(); err != nil {
			return err
		}
		s.hookPgid = cmd.Process.Pid
		return nil
	}, &cmd.Process)
	if err != nil {
		s.out.Event(proto.EvBeforeStop, map[string]any{"phase": "done", "exitCode": -1, "error": err.Error()})
		return
	}
	pgid := cmd.Process.Pid
	ids := []string{"beforeStop:stdout", "beforeStop:stderr"}
	chans := []string{"stdout", "stderr"}
	drain := copyOutputs([]io.Reader{stdout, stderr}, func(i int, b []byte) { s.out.WriteAs(ids[i], chans[i], b) })
	timedOut := false
	var ws syscall.WaitStatus
wait:
	for {
		s.mu.Lock()
		by, moved := s.hookBy, s.hookMoved
		s.mu.Unlock()
		select {
		case ws = <-exited:
			break wait
		case <-moved:
			// A later stop moved the deadline in.
		case <-time.After(time.Until(by)):
			timedOut = true
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			ws = <-exited
			break wait
		}
	}
	s.mu.Lock()
	s.hookPgid = 0
	s.mu.Unlock()
	// Background children go with the hook; the shared drain is bounded.
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
	drain()
	s.out.Event(proto.EvBeforeStop, map[string]any{"phase": "done", "exitCode": exitCode(ws), "timedOut": timedOut})
}

func (s *Shim) environment(secrets map[string]string) []string {
	env := map[string]string{
		"PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
	}
	// Keep what the image set (PATH, LANG, …), minus the shim's own.
	for _, kv := range os.Environ() {
		k, v, _ := strings.Cut(kv, "=")
		env[k] = v
	}
	env["HOME"] = s.user.home
	env["USER"] = s.user.name
	env["LUX_RUN_ID"] = s.cfg.RunID
	env["LUX_EPOCH"] = strconv.Itoa(s.cfg.Epoch)
	if s.cfg.InputsDir != "" {
		env["LUX_INPUTS"] = s.cfg.InputsDir
	}
	for i, svc := range s.cfg.Services {
		k, v := ServiceEnv(svc.Name)
		env[k] = v
		if svc.Loopback {
			env[k+"_URL"] = "http://" + ServiceAddr(i)
		}
	}
	if s.registry != nil {
		env["LUX_REGISTRY"] = s.registryAddr
	}
	for k, v := range s.cfg.Env {
		env[k] = v
	}
	for _, sec := range s.cfg.Secrets {
		if sec.As == "env" && !sec.RunnerOnly {
			env[sec.Name] = secrets[sec.Name]
		}
	}
	out := make([]string, 0, len(env))
	for k, v := range env {
		out = append(out, k+"="+v)
	}
	return out
}

// writeSecretFiles places the Run's file secrets, and any credential files
// its adapter's agent needs (see adapter.CredentialFiles).
func (s *Shim) writeSecretFiles(values map[string]string, ad adapter.Adapter) error {
	for _, sec := range s.cfg.Secrets {
		if sec.As != "file" || sec.RunnerOnly {
			continue
		}
		if err := s.placeSecret(sec.Name, sec.Path, []byte(values[sec.Name])); err != nil {
			return err
		}
	}
	// Secrets the adapter's agent reads from files (Codex's auth.json,
	// Claude Code's MCP config).
	if cf, ok := ad.(adapter.CredentialFiles); ok {
		for path, content := range cf.CredentialFiles(s.cfg, values, s.user.home) {
			// Named with the reserved prefix (by the adapter, for a file on
			// the tmpfs): never a user secret's file.
			var err error
			if filepath.Dir(path) == proto.ShimSecretsDir {
				err = s.writeSecret(filepath.Base(path), content)
			} else {
				err = s.placeSecret(spec.ReservedSecretPrefix+filepath.Base(filepath.Dir(path))+"-"+filepath.Base(path), path, content)
			}
			if err != nil {
				return err
			}
		}
	}
	if s.user.uid != 0 {
		_ = os.Chown(proto.ShimSecretsDir, s.user.uid, s.user.gid)
	}
	return nil
}

// placeSecret writes a secret's value on the secrets tmpfs and links it
// into place. The link can live on a state volume; the value never does,
// so it is never in a snapshot.
func (s *Shim) placeSecret(name, path string, value []byte) error {
	if err := s.writeSecret(name, value); err != nil {
		return err
	}
	src := filepath.Join(proto.ShimSecretsDir, name)
	if err := s.mkdirForWorkload(filepath.Dir(path)); err != nil {
		return err
	}
	os.Remove(path)
	if err := os.Symlink(src, path); err != nil {
		return err
	}
	_ = os.Lchown(path, s.user.uid, s.user.gid)
	return nil
}

// writeSecret writes a value on the secrets tmpfs, readable only by the
// workload user.
func (s *Shim) writeSecret(name string, value []byte) error {
	src := filepath.Join(proto.ShimSecretsDir, name)
	if err := os.WriteFile(src, value, 0o400); err != nil {
		return err
	}
	_ = os.Chown(src, s.user.uid, s.user.gid)
	return nil
}

// workloadCommand is the workload's argv and environment (env with what
// its adapter adds). An adapter that reads that environment
// (adapter.WorkloadEnv) is given it before it builds the argv.
func workloadCommand(ad adapter.Adapter, cfg proto.ShimConfig, env []string) ([]string, []string, error) {
	env = withAdapterEnv(env, ad, cfg)
	if we, ok := ad.(adapter.WorkloadEnv); ok {
		we.WorkloadEnv(env)
	}
	argv, err := ad.Command(cfg)
	return argv, env, err
}

// withAdapterEnv is the workload's environment: env plus what its adapter
// adds (see adapter.Environment).
func withAdapterEnv(env []string, ad adapter.Adapter, cfg proto.ShimConfig) []string {
	e, ok := ad.(adapter.Environment)
	if !ok {
		return env
	}
	out := slices.Clone(env)
	for k, v := range e.Environment(cfg) {
		out = append(out, k+"="+v)
	}
	return out
}

// mkdirForWorkload creates dir and its missing parents, for a path the
// shim (root) makes on the workload's behalf: a secret under the user's
// home (say ~/.config/tool/key). Directories it
// creates inside the workload's own space (its home, or a volume) are the
// workload user's, so the workload can write next to them; anything else
// it creates stays root's. Directories that already existed are never
// touched.
func (s *Shim) mkdirForWorkload(dir string) error {
	var missing []string
	for d := dir; d != "/" && d != "."; d = filepath.Dir(d) {
		_, err := os.Stat(d)
		if err == nil {
			break
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		missing = append(missing, d)
	}
	for i := len(missing) - 1; i >= 0; i-- {
		d := missing[i]
		if err := os.Mkdir(d, 0o755); err != nil {
			if errors.Is(err, fs.ErrExist) {
				continue // created meanwhile by someone else: not ours
			}
			return err
		}
		if s.workloadOwns(d) {
			_ = os.Chown(d, s.user.uid, s.user.gid)
		}
	}
	return nil
}

// workloadOwns: path is under the workload user's home or a volume.
func (s *Shim) workloadOwns(path string) bool {
	if s.user.uid == 0 {
		return false
	}
	for _, root := range append([]string{s.user.home}, s.cfg.VolumePaths...) {
		if root != "/" && spec.Under(path, root) {
			return true
		}
	}
	return false
}

// prepareVolumes hands a fresh (root-owned) volume's root to the workload
// user, so a non-root workload can write to it, and the directories the
// runner's engine-store mounts made on the way (cfg.MadeParents).
func (s *Shim) prepareVolumes() {
	if s.user.uid == 0 {
		return
	}
	for _, p := range s.cfg.VolumePaths {
		fi, err := os.Stat(p)
		if err != nil {
			continue
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Uid == 0 {
			_ = os.Chown(p, s.user.uid, s.user.gid)
		}
	}
	for _, d := range s.cfg.MadeParents {
		s.ownMade(d)
	}
}

// ownMade hands directory d, which an engine-store mount made as root, to
// the workload user. It walks down to d from / one directory fd at a time
// with O_NOFOLLOW and chowns through d's fd: a link on the way (the workload
// can plant one on a state volume, or swap one in meanwhile) stops it, and
// nothing but d is ever touched.
func (s *Shim) ownMade(d string) {
	d = filepath.Clean(d)
	if !filepath.IsAbs(d) || d == "/" {
		return
	}
	fd, err := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	for _, part := range strings.Split(strings.TrimPrefix(d, "/"), "/") {
		next, err := unix.Openat(fd, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		unix.Close(fd)
		if err != nil {
			return // a link, or gone: stop, never follow
		}
		fd = next
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if unix.Fstat(fd, &st) == nil && st.Uid == 0 {
		_ = unix.Fchown(fd, s.user.uid, s.user.gid)
	}
}

func (s *Shim) command(argv []string, env []string) *exec.Cmd {
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Env = env
	cmd.Dir = s.cfg.Workdir
	if cmd.Dir == "" {
		cmd.Dir = s.user.home
	}
	if _, err := os.Stat(cmd.Dir); err != nil {
		cmd.Dir = "/"
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if s.workCgroup != nil {
		cmd.SysProcAttr.UseCgroupFD = true
		cmd.SysProcAttr.CgroupFD = int(s.workCgroup.Fd())
	}
	if s.user.uid != 0 || s.user.gid != 0 {
		cmd.SysProcAttr.Credential = &syscall.Credential{Uid: uint32(s.user.uid), Gid: uint32(s.user.gid), Groups: s.user.groups}
	}
	// Resolve argv[0] with the workload's PATH, not the shim's.
	if !strings.Contains(argv[0], "/") {
		for _, kv := range env {
			if p, ok := strings.CutPrefix(kv, "PATH="); ok {
				for _, dir := range filepath.SplitList(p) {
					cand := filepath.Join(dir, argv[0])
					if fi, err := os.Stat(cand); err == nil && !fi.IsDir() && fi.Mode()&0o111 != 0 {
						cmd.Path = cand
						cmd.Err = nil
						break
					}
				}
			}
		}
	}
	return cmd
}

func (s *Shim) runInit(env []string) (int, error) {
	s.out.Event(proto.EvInit, map[string]any{"phase": "start"})
	cmd := s.command([]string{"/bin/sh", "-c", s.cfg.Init}, env)
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	s.mu.Lock()
	if err := cmd.Start(); err != nil {
		s.mu.Unlock()
		return -1, err
	}
	s.initPid = cmd.Process.Pid
	s.mu.Unlock()
	chans := []string{"stdout", "stderr"}
	drain := copyOutputs([]io.Reader{stdout, stderr}, func(i int, b []byte) { s.out.Write(chans[i], b) })
	ws := <-s.initCh
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	drain()
	s.mu.Lock()
	s.initPid = 0
	s.mu.Unlock()
	code := exitCode(ws)
	s.out.Event(proto.EvInit, map[string]any{"phase": "done", "exitCode": code})
	return code, nil
}

// errReclaimed: a spot reclamation arrived before the workload started.
var errReclaimed = errors.New("reclaimed before start")

func (s *Shim) startWorkload(argv []string, env []string) (*adapter.Process, error) {
	cmd := s.command(argv, env)
	if s.cfg.TTY {
		return s.startWorkloadTTY(cmd, argv)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Under the lock reclaim reads proc with: either it signals this
	// process, or this never starts.
	if s.reclaimed {
		return nil, errReclaimed
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", argv[0], err)
	}
	s.workPid = cmd.Process.Pid
	s.proc = &adapter.Process{Cmd: cmd, Stdin: stdin, Stdout: stdout, Stderr: stderr}
	return s.proc, nil
}

// startWorkloadTTY starts a generic workload on a PTY (workload.tty): its
// terminal output goes to the output file as stdout, and to whoever is
// attached; input goes to the terminal.
func (s *Shim) startWorkloadTTY(cmd *exec.Cmd, argv []string) (*adapter.Process, error) {
	cmd.SysProcAttr.Setpgid = false // a session leader, as a PTY makes it
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reclaimed {
		return nil, errReclaimed
	}
	ptmx, err := pty.StartWithSize(cmd, winsize(0, 0))
	if err != nil {
		return nil, fmt.Errorf("start %s: %w", argv[0], err)
	}
	s.workPid = cmd.Process.Pid
	s.term = newTerminal(ptmx, 24, 80)
	s.proc = &adapter.Process{Cmd: cmd, Stdin: ptmx, Stdout: io.NopCloser(s.term), Stderr: io.NopCloser(strings.NewReader(""))}
	return s.proc, nil
}

func copyTo(r io.Reader, f func([]byte)) {
	buf := make([]byte, 32<<10)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			f(append([]byte{}, buf[:n]...))
		}
		if err != nil {
			return
		}
	}
}

// sink connects an adapter to the output file.
type sink struct{ s *Shim }

func (k *sink) Stdout(p []byte)            { k.s.out.Write("stdout", p) }
func (k *sink) EndMessage()                { k.s.out.EndLine("stdout") }
func (k *sink) Stderr(p []byte)            { k.s.out.Write("stderr", p) }
func (k *sink) Event(typ string, data any) { k.s.out.Event(typ, data) }
func (k *sink) Stream(typ, key, text string, wrap func(string) any) {
	k.s.out.Stream(typ, key, text, wrap)
}
func (k *sink) Session(id string) { k.s.out.Event(proto.EvSession, map[string]string{"sessionId": id}) }
func (k *sink) Activity(idle bool) {
	a := "busy"
	if idle {
		a = "idle"
	}
	k.s.out.Event(proto.EvActivity, map[string]string{"activity": a})
}
func (k *sink) InputAccepted(in proto.Input, d adapter.Delivery) {
	if k.advance(in.RequestID, inputAnswered|inputAccepted, 0) {
		// Without a receipt, this is the input's last record.
		k.input(in, proto.InputAccepted, map[string]any{"lands": d.Lands, "receipt": d.Receipt}, nil, !d.Receipt)
	}
}

func (k *sink) InputConsumed(requestID string) {
	if k.advance(requestID, inputEnded, inputAccepted) {
		k.s.attachmentsOf(requestID, true)
		k.s.out.Event(proto.EvInputConsumed, map[string]string{"requestId": requestID})
	}
}

// InputFailed is lux.input phase failed when the input was never
// accepted, else lux.input.failed.
func (k *sink) InputFailed(in proto.Input, err error) {
	if k.advance(in.RequestID, inputAnswered, 0) {
		k.input(in, proto.InputFailed, nil, err, true)
		return
	}
	if k.advance(in.RequestID, inputEnded, inputAccepted) {
		d := map[string]any{"requestId": in.RequestID, "error": err.Error()}
		if m := k.s.attachmentsOf(in.RequestID, true); m != nil {
			d["attachments"] = m
		}
		k.s.out.Event(proto.EvInputFailed, d)
	}
}

// What the shim has recorded of an input, so each record is written at
// most once per request id whatever an adapter reports twice.
const (
	inputAnswered uint8 = 1 << iota // lux.input written
	inputAccepted                   // ... as accepted
	inputEnded                      // lux.input.consumed or lux.input.failed written
)

// advance sets bits on the input's state and reports whether that is new:
// none of bits was set yet and every bit of need was.
func (k *sink) advance(id string, bits, need uint8) bool {
	if id == "" {
		return false
	}
	k.s.mu.Lock()
	defer k.s.mu.Unlock()
	if k.s.inputPhases == nil {
		k.s.inputPhases = map[string]uint8{}
	}
	st := k.s.inputPhases[id]
	if st&bits != 0 || st&need != need {
		return false
	}
	k.s.inputPhases[id] = st | bits
	return true
}

// input writes an input's lux.input record; last: no record of it follows.
func (k *sink) input(in proto.Input, phase string, extra map[string]any, err error, last bool) {
	// What was delivered, up to a limit (the record stream is not for
	// whole files); secrets in it are redacted like all output.
	d := map[string]any{"requestId": in.RequestID, "phase": phase}
	maps.Copy(d, extra)
	// Images: what they were, never their bytes.
	meta := k.s.attachmentsOf(in.RequestID, last)
	if meta == nil {
		meta = spec.AttachmentsMeta(in.Attachments)
	}
	if meta != nil {
		d["attachments"] = meta
	}
	text := in.Text
	if text == "" && len(in.Raw) > 0 {
		text = string(in.Raw)
	}
	if text != "" {
		var cut bool
		if text, cut = k.redactCut(text, maxAckedText); cut {
			d["truncated"] = true
		}
		d["text"] = text
	}
	if err != nil {
		d["error"] = err.Error()
	}
	k.s.out.Event(proto.EvInputAck, d)
}

// redactCut is text redacted, then cut to at most max bytes, and whether
// it was cut. Redacted before it is cut, so a secret straddling the cut is
// not half kept; cut on a rune boundary, and not inside a redaction marker.
func (k *sink) redactCut(text string, max int) (string, bool) {
	text = k.s.red.Redact(text)
	if len(text) <= max {
		return text, false
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	if open := strings.LastIndex(text[:cut], "["); open >= 0 && strings.HasPrefix(text[open:], "[REDACTED:") &&
		!strings.Contains(text[open:cut], "]") {
		cut = open
	}
	return text[:cut], true
}

// Compacted writes lux.compacted: the summary redacted like any agent
// output and capped at proto.MaxCompactionSummary.
func (k *sink) Compacted(c proto.Compaction) {
	c.SummaryTruncated = false
	if c.Summary != "" {
		c.Summary, c.SummaryTruncated = k.redactCut(c.Summary, proto.MaxCompactionSummary)
	}
	k.s.out.Event(proto.EvCompacted, c)
}

func (k *sink) Clip(text string, max int) (string, bool) { return k.redactCut(text, max) }

// maxAckedText caps the input text an ack repeats.
const maxAckedText = 64 << 10

// ---- users ------------------------------------------------------------------

type userInfo struct {
	name     string
	uid, gid int
	home     string
	// groups: the process's groups (primary first), set by setgroups
	// when the workload does not run as root (command).
	groups []uint32
}

// lookupUser resolves the workload user against the image's /etc/passwd,
// with its primary group only (resolveGroups adds the others).
func lookupUser(spec string) (*userInfo, error) {
	b, _ := os.ReadFile(etcPasswd)
	u, err := passwd.Lookup(spec, b)
	if err != nil {
		return nil, err
	}
	return &userInfo{name: u.Name, uid: u.UID, gid: u.GID, home: u.Home, groups: []uint32{uint32(u.GID)}}, nil
}

// ngroupsMax is the kernel's NGROUPS_MAX: setgroups takes no more.
const ngroupsMax = 65536

// The files lookupUser and resolveGroups read (variables for tests).
var (
	etcPasswd     = "/etc/passwd"
	procGidMap    = "/proc/self/gid_map"
	procSetgroups = "/proc/self/setgroups"
)

// resolveGroups adds to u's primary group the supplementary groups the
// runner read from the image (cfg.Groups), keeping only what setgroups can
// take here; anything left out is warned of once. The shim reads no
// /etc/group. With no groups supplied, or for root (which runs with no
// credential change), u keeps its primary group only and nothing is read.
func (s *Shim) resolveGroups(u *userInfo) {
	if (u.uid == 0 && u.gid == 0) || len(s.cfg.Groups) == 0 {
		return
	}
	gidMap, _ := os.ReadFile(procGidMap)
	setgroups, _ := os.ReadFile(procSetgroups)
	groups, warn := workloadGroups(u.name, u.gid, s.cfg.Groups, gidMap, setgroups)
	u.groups = groups
	if warn != "" {
		fmt.Fprintln(os.Stderr, "lux-shim:", warn)
		s.out.Event(proto.EvWarning, map[string]any{"message": warn})
	}
}

// workloadGroups is the group list of user name: primary, then each of
// extra (the primary and repeats skipped) that the container's user
// namespace can set (gidMap is /proc/self/gid_map, setgroups
// /proc/self/setgroups), at most ngroupsMax in all. The primary is always
// kept, as before. warn says what was left out, if anything.
func workloadGroups(name string, primary int, extra []int, gidMap, setgroups []byte) ([]uint32, string) {
	only := []uint32{uint32(primary)}
	seen := map[int]bool{primary: true}
	var gids []int
	for _, g := range extra {
		if g >= 0 && g <= math.MaxUint32 && !seen[g] {
			seen[g] = true
			gids = append(gids, g)
		}
	}
	if len(gids) == 0 {
		return only, ""
	}
	if strings.TrimSpace(string(setgroups)) == "deny" {
		return only, fmt.Sprintf("workload user %s: supplementary groups %v not set: setgroups is denied in this user namespace", name, gids)
	}
	ranges := parseIDMap(gidMap)
	if len(ranges) == 0 {
		return only, fmt.Sprintf("workload user %s: supplementary groups %v not set: the user namespace's gid map is unreadable", name, gids)
	}
	out := only
	var dropped []int
	for _, g := range gids {
		if ranges.contains(g) {
			out = append(out, uint32(g))
		} else {
			dropped = append(dropped, g)
		}
	}
	var warns []string
	if len(dropped) > 0 {
		warns = append(warns, fmt.Sprintf("supplementary groups %v not set: not mapped in the container's user namespace", dropped))
	}
	if len(out) > ngroupsMax {
		warns = append(warns, fmt.Sprintf("%d supplementary groups not set: more than NGROUPS_MAX (%d)", len(out)-ngroupsMax, ngroupsMax))
		out = out[:ngroupsMax]
	}
	if len(warns) == 0 {
		return out, ""
	}
	return out, "workload user " + name + ": " + strings.Join(warns, "; ")
}

type idRange struct{ inside, count uint64 }

type idMap []idRange

// parseIDMap reads /proc/<pid>/{uid,gid}_map: "inside outside count" lines.
func parseIDMap(b []byte) idMap {
	var m idMap
	for _, l := range strings.Split(string(b), "\n") {
		f := strings.Fields(l)
		if len(f) != 3 {
			continue
		}
		in, err1 := strconv.ParseUint(f[0], 10, 32)
		n, err2 := strconv.ParseUint(f[2], 10, 32)
		if err1 != nil || err2 != nil || n == 0 {
			continue
		}
		m = append(m, idRange{in, n})
	}
	return m
}

func (m idMap) contains(id int) bool {
	for _, r := range m {
		if id >= 0 && uint64(id) >= r.inside && uint64(id) < r.inside+r.count {
			return true
		}
	}
	return false
}
