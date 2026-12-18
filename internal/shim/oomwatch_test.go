package shim

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

func writeEvents(t *testing.T, dir string, oom, oomKill int64) {
	t.Helper()
	b := fmt.Appendf(nil, "low 0\nhigh 0\nmax 12\noom %d\noom_kill %d\noom_group_kill 0\n", oom, oomKill)
	// Through a rename, as a whole: the poller never reads a partial file.
	tmp := filepath.Join(dir, ".memory.events.local")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, "memory.events.local")); err != nil {
		t.Fatal(err)
	}
}

func TestOOMWatchRootOnly(t *testing.T) {
	root := fakeCgroup(t, "cpu memory pids")
	writeEvents(t, root, 4, 2) // carried over from an earlier start
	w, err := newOOMWatch((&Shim{}).runMemoryEvents(root))
	if err != nil {
		t.Fatal(err)
	}
	if _, fired, err := w.poll(); fired || err != nil {
		t.Fatalf("the baseline fired (%v)", err)
	}
	// oom without oom_kill: reclaimed or limited, nobody killed.
	writeEvents(t, root, 9, 2)
	if _, fired, _ := w.poll(); fired {
		t.Fatal("oom alone fired")
	}
	writeEvents(t, root, 10, 3)
	if n, fired, _ := w.poll(); !fired || n != 1 {
		t.Fatalf("+1: count %d fired %v", n, fired)
	}
	if _, fired, _ := w.poll(); fired {
		t.Fatal("fired again without an increase")
	}
	writeEvents(t, root, 12, 5)
	if n, fired, _ := w.poll(); !fired || n != 3 {
		t.Fatalf("+2: count %d fired %v, want one firing with 3", n, fired)
	}
	if _, fired, _ := w.poll(); fired {
		t.Fatal("+2 fired twice")
	}
}

func TestOOMWatchRootAndMain(t *testing.T) {
	root := withChildren(t, fakeCgroup(t, "cpu memory pids"))
	writeEvents(t, root, 0, 1)
	writeEvents(t, filepath.Join(root, mainCgroup), 0, 1)
	f, err := os.Open(filepath.Join(root, mainCgroup))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s := &Shim{workCgroup: f}
	// A nested container's own cgroup is not watched.
	other := filepath.Join(root, workloadCgroup, "ctr")
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatal(err)
	}
	writeEvents(t, other, 3, 3)
	w, err := newOOMWatch(s.runMemoryEvents(root))
	if err != nil {
		t.Fatal(err)
	}
	if len(w.paths) != 2 || w.base != 2 {
		t.Fatalf("paths %v base %d", w.paths, w.base)
	}
	writeEvents(t, other, 9, 9)
	if _, fired, _ := w.poll(); fired {
		t.Fatal("a nested container's kill fired")
	}
	writeEvents(t, filepath.Join(root, mainCgroup), 1, 2)
	if n, fired, _ := w.poll(); !fired || n != 1 {
		t.Fatalf("main +1: %d %v", n, fired)
	}
	writeEvents(t, root, 1, 2)
	if n, fired, _ := w.poll(); !fired || n != 2 {
		t.Fatalf("root +1: %d %v", n, fired)
	}
}

// oomRecords are the memory.oom_kill and lux.warning records in path.
func oomRecords(t *testing.T, path string) (kills []map[string]any, warnings []string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(strings.TrimSpace(string(b)), "\n") {
		if line == "" {
			continue
		}
		var rec proto.Record
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		var ev struct {
			Type string         `json:"type"`
			Data map[string]any `json:"data"`
		}
		_ = json.Unmarshal(rec.Event, &ev)
		switch ev.Type {
		case proto.EvMemoryOOMKill:
			kills = append(kills, ev.Data)
		case proto.EvWarning:
			warnings = append(warnings, ev.Data["message"].(string))
		}
	}
	return kills, warnings
}

// The watcher writes one record per increase with the cumulative count and
// the Run's memory.max, and ends when told to.
func TestWatchOOMKillsRecords(t *testing.T) {
	root := fakeCgroup(t, "cpu memory pids")
	writeEvents(t, root, 7, 4)
	path := filepath.Join(t.TempDir(), "out.jsonl")
	out, err := OpenOutput(path, NewRedactor(nil))
	if err != nil {
		t.Fatal(err)
	}
	s := &Shim{out: out}
	s.startOOMWatch(root, 5*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	writeEvents(t, root, 8, 5)
	waitFor(t, func() bool { k, _ := oomRecords(t, path); return len(k) == 1 }, "no record of the first kill")
	writeEvents(t, root, 9, 7)
	waitFor(t, func() bool { k, _ := oomRecords(t, path); return len(k) == 2 }, "no record of the second")
	time.Sleep(30 * time.Millisecond)
	s.stopOOMWatch()
	kills, warnings := oomRecords(t, path)
	if len(kills) != 2 || len(warnings) != 0 {
		t.Fatalf("kills %v warnings %v", kills, warnings)
	}
	if kills[0]["count"] != 1.0 || kills[1]["count"] != 3.0 || kills[1]["limitBytes"] != 268435456.0 {
		t.Fatalf("records %v", kills)
	}
}

// A counter the shim cannot read disables the watcher, with one warning.
func TestWatchOOMKillsUnreadable(t *testing.T) {
	for name, setup := range map[string]func(root string){
		"missing": func(string) {},
		"no oom_kill": func(root string) {
			_ = os.WriteFile(filepath.Join(root, "memory.events.local"), []byte("oom 3\n"), 0o644)
		},
		"gone midway": func(root string) { writeEvents(t, root, 0, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			root := fakeCgroup(t, "cpu memory pids")
			setup(root)
			path := filepath.Join(t.TempDir(), "out.jsonl")
			out, err := OpenOutput(path, NewRedactor(nil))
			if err != nil {
				t.Fatal(err)
			}
			s := &Shim{out: out}
			s.startOOMWatch(root, 5*time.Millisecond)
			if name == "gone midway" {
				time.Sleep(20 * time.Millisecond)
				_ = os.Remove(filepath.Join(root, "memory.events.local"))
			}
			waitFor(t, func() bool { _, w := oomRecords(t, path); return len(w) > 0 }, "no warning")
			s.stopOOMWatch()
			kills, warnings := oomRecords(t, path)
			if len(kills) != 0 || len(warnings) != 1 || !strings.Contains(warnings[0], "out-of-memory kills") {
				t.Fatalf("kills %v warnings %v", kills, warnings)
			}
		})
	}
}

// A kill after the last tick, just before the shim exits, is still
// recorded: finish closes the output (closeOutput) only after the watcher
// polled once more.
func TestCloseOutputPollsOOMKillsOnceMore(t *testing.T) {
	root := fakeCgroup(t, "cpu memory pids")
	writeEvents(t, root, 0, 0)
	path := filepath.Join(t.TempDir(), "out.jsonl")
	out, err := OpenOutput(path, NewRedactor(nil))
	if err != nil {
		t.Fatal(err)
	}
	s := &Shim{out: out}
	s.startOOMWatch(root, time.Hour)
	writeEvents(t, root, 1, 1)
	s.closeOutput()
	s.stopOOMWatch() // a second stop does nothing
	kills, _ := oomRecords(t, path)
	if len(kills) != 1 || kills[0]["count"] != 1.0 {
		t.Fatalf("kills %v", kills)
	}
}

// setupCgroups (run's) starts the watcher after delegation, on the cgroups
// delegation chose: a kill in workload/main is recorded.
func TestSetupCgroupsWatchesAfterDelegation(t *testing.T) {
	root := withChildren(t, fakeCgroup(t, "cpu memory pids"))
	writeEvents(t, root, 0, 0)
	writeEvents(t, filepath.Join(root, mainCgroup), 0, 0)
	path := filepath.Join(t.TempDir(), "out.jsonl")
	out, err := OpenOutput(path, NewRedactor(nil))
	if err != nil {
		t.Fatal(err)
	}
	user := fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid())
	s := &Shim{cfg: proto.ShimConfig{DelegateCgroup: true, User: user}, out: out}
	old := giveCgroup
	t.Cleanup(func() { giveCgroup = old })
	giveCgroup = func(string, int, int) error { return nil }
	s.setupCgroups(root, func(int) error { return nil })
	if s.workCgroup == nil {
		t.Fatal("not delegated")
	}
	defer s.workCgroup.Close()
	writeEvents(t, filepath.Join(root, mainCgroup), 1, 1)
	s.stopOOMWatch()
	kills, warnings := oomRecords(t, path)
	if len(kills) != 1 || kills[0]["count"] != 1.0 {
		t.Fatalf("kills %v warnings %v", kills, warnings)
	}
}
