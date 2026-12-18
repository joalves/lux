package shim

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

// oomWatchEvery is how often the shim reads the Run's oom_kill counters.
const oomWatchEvery = time.Second

// oomWatch follows oom_kill in the cgroups that enforce the Run's own
// memory limit (runMemoryEvents, the ones placementMemoryOOM sums).
type oomWatch struct {
	paths []string
	base  int64 // at the shim's start: what an earlier start left
	last  int64
}

func (w *oomWatch) read() (int64, error) {
	var sum int64
	for _, p := range w.paths {
		n, err := memoryEvent(p, "oom_kill")
		if err != nil {
			return 0, err
		}
		sum += n
	}
	return sum, nil
}

func newOOMWatch(paths []string) (*oomWatch, error) {
	w := &oomWatch{paths: paths}
	n, err := w.read()
	if err != nil {
		return nil, err
	}
	w.base, w.last = n, n
	return w, nil
}

// poll returns the kills since the baseline when there are more than at
// the last poll.
func (w *oomWatch) poll() (count int64, fired bool, err error) {
	n, err := w.read()
	if err != nil {
		return 0, false, err
	}
	if n <= w.last {
		return 0, false, nil
	}
	w.last = n
	return n - w.base, true, nil
}

// setupCgroups delegates the Run's cgroup, then watches the cgroups
// delegation decided on for OOM kills, until finish stops it.
func (s *Shim) setupCgroups(root string, probe func(int) error) {
	s.delegateAt(root, probe)
	s.startOOMWatch(root, oomWatchEvery)
}

// startOOMWatch takes the baseline of the cgroups as they are now and
// follows them; stopOOMWatch ends it after one last poll, so a kill since
// the last tick is still recorded.
func (s *Shim) startOOMWatch(root string, every time.Duration) {
	w, err := newOOMWatch(s.runMemoryEvents(root))
	if err != nil {
		s.oomWatchFailed(err)
		return
	}
	done, ended := make(chan struct{}), make(chan struct{})
	go func() { defer close(ended); s.followOOMKills(root, w, every, done) }()
	s.oomStop = func() { close(done); <-ended }
}

func (s *Shim) stopOOMWatch() {
	if s.oomStop != nil {
		s.oomStop()
		s.oomStop = nil
	}
}

// closeOutput closes the output file at the shim's end, after the OOM
// watcher's last poll has written to it.
func (s *Shim) closeOutput() {
	s.stopOOMWatch()
	s.out.Close()
}

// oomWatchFailed warns, once, that the watcher is disabled.
func (s *Shim) oomWatchFailed(err error) {
	msg := "out-of-memory kills will not be reported while the Run runs: " + err.Error()
	fmt.Fprintln(os.Stderr, "lux-shim:", msg)
	s.out.Event(proto.EvWarning, map[string]any{"message": msg})
}

// followOOMKills records a memory.oom_kill event each poll w's oom_kill
// sum has grown, and polls once more when done closes. A counter it
// cannot read disables it.
func (s *Shim) followOOMKills(root string, w *oomWatch, every time.Duration, done <-chan struct{}) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		final := false
		select {
		case <-done:
			final = true
		case <-t.C:
		}
		count, fired, err := w.poll()
		if err != nil {
			s.oomWatchFailed(err)
			return
		}
		if fired {
			data := map[string]any{"count": count}
			if limit, ok := memoryMax(root); ok {
				data["limitBytes"] = limit
			}
			s.out.Event(proto.EvMemoryOOMKill, data)
		}
		if final {
			return
		}
	}
}

// memoryMax is the cgroup at root's memory.max; false for "max" or none.
func memoryMax(root string) (int64, bool) {
	b, err := os.ReadFile(filepath.Join(root, "memory.max"))
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	return n, err == nil && n > 0
}
