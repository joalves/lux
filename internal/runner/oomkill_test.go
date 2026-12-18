package runner

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/marcioapm/lux/internal/proto"
)

// oomKillReports are the memory.oom_kill reports luxd got, with their
// frames' epochs.
func (f *finishFixture) oomKillReports() (evs []proto.RunEvent, epochs []int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, fr := range f.reports {
		var ev proto.RunEvent
		if fr.Type == proto.MsgRunEvent && json.Unmarshal(fr.Data, &ev) == nil && ev.Type == proto.EvMemoryOOMKill {
			evs, epochs = append(evs, ev), append(epochs, fr.Epoch)
		}
	}
	return evs, epochs
}

// waitOOMKills waits until luxd has n memory.oom_kill reports and the
// runner has finished delivering them.
func (f *finishFixture) waitOOMKills(t *testing.T, n int) []proto.RunEvent {
	t.Helper()
	waitFor(t, "memory.oom_kill reports", func() bool {
		evs, _ := f.oomKillReports()
		f.p.mu.Lock()
		defer f.p.mu.Unlock()
		return len(evs) >= n && !f.p.oomSending
	})
	evs, _ := f.oomKillReports()
	if len(evs) != n {
		t.Fatalf("%d memory.oom_kill reports, want %d: %+v", len(evs), n, evs)
	}
	return evs
}

func (f *finishFixture) oomKillsSaved(t *testing.T) int64 {
	t.Helper()
	st, err := readRunState(f.p.dir)
	if err != nil {
		t.Fatal(err)
	}
	return st.OOMKillsReported
}

// The shim's memory.oom_kill records reach luxd as the placement's Run
// events, with its epoch, count and limit, once per count: a runner that
// reads the output file again (a restart re-adopting the container)
// reports none of them twice.
func TestOOMKillRecordsAreReportedOnce(t *testing.T) {
	f := newFinishFixture(t)
	appendEvent(t, f, proto.EvMemoryOOMKill, map[string]any{"count": 1, "limitBytes": 8116629504})
	appendEvent(t, f, proto.EvMemoryOOMKill, map[string]any{"count": 3, "limitBytes": 8116629504})
	tailToEnd(f)
	evs := f.waitOOMKills(t, 2)
	if _, epochs := f.oomKillReports(); epochs[0] != 1 || epochs[1] != 1 {
		t.Fatalf("epochs %v", epochs)
	}
	if evs[0].Data["count"] != 1.0 || evs[1].Data["count"] != 3.0 || evs[1].Data["limitBytes"] != 8116629504.0 {
		t.Fatalf("data %+v", evs)
	}
	if n := f.oomKillsSaved(t); n != 3 {
		t.Fatalf("saved %d", n)
	}

	// A re-adopted placement starts from state.json.
	st, err := readRunState(f.p.dir)
	if err != nil {
		t.Fatal(err)
	}
	f.p.mu.Lock()
	f.p.state, f.p.oomKills = st, 0
	f.p.mu.Unlock()
	appendEvent(t, f, proto.EvMemoryOOMKill, map[string]any{"count": 4})
	tailToEnd(f)
	evs = f.waitOOMKills(t, 3)
	if evs[2].Data["count"] != 4.0 {
		t.Fatalf("after the re-read: %+v", evs)
	}
	// Without the shim's limit, the runner's own.
	if _, ok := evs[2].Data["limitBytes"]; ok {
		t.Fatalf("a limit with neither known: %+v", evs[2])
	}
	f.p.mu.Lock()
	f.p.memoryLimit = 1 << 30
	f.p.mu.Unlock()
	appendEvent(t, f, proto.EvMemoryOOMKill, map[string]any{"count": 5})
	tailToEnd(f)
	if evs = f.waitOOMKills(t, 4); evs[3].Data["limitBytes"] != float64(1<<30) {
		t.Fatalf("runner's limit: %+v", evs)
	}
}

// A report luxd refuses (not as stale) is sent again until it is acked,
// without holding up the tailer; state.json has the count only once luxd
// acked it.
func TestOOMKillReportIsRetriedUntilAcked(t *testing.T) {
	f := newFinishFixture(t)
	if err := f.p.saveState(); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.holdObservation = proto.EvMemoryOOMKill
	f.mu.Unlock()
	appendEvent(t, f, proto.EvMemoryOOMKill, map[string]any{"count": 2})
	done := make(chan struct{})
	go func() { defer close(done); tailToEnd(f) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the tailer waited on the report")
	}
	f.waitHeld(t)
	f.mu.Lock()
	held := f.held
	f.held = nil
	f.mu.Unlock()
	for _, fr := range held {
		f.r.conn.dispatch(context.Background(), proto.Frame{Type: proto.MsgNack, ID: fr.ID,
			Data: proto.Marshal(proto.Nack{Error: "database unavailable"})})
	}
	// The retry comes; until it is acked nothing is saved.
	f.waitHeld(t)
	if n := f.oomKillsSaved(t); n != 0 {
		t.Fatalf("saved %d before an ack", n)
	}
	if evs, _ := f.oomKillReports(); len(evs) != 0 {
		t.Fatalf("reports %+v", evs)
	}
	f.mu.Lock()
	f.holdObservation = ""
	f.mu.Unlock()
	f.ackHeld()
	if evs := f.waitOOMKills(t, 1); evs[0].Data["count"] != 2.0 {
		t.Fatalf("data %+v", evs)
	}
	if n := f.oomKillsSaved(t); n != 2 {
		t.Fatalf("saved %d after the ack", n)
	}
}

// A stale nack ends delivery: the counts still pending are dropped, not
// retried, and the placement can start a delivery again.
func TestOOMKillDeliveryStopsOnStaleNack(t *testing.T) {
	f := newFinishFixture(t)
	if err := f.p.saveState(); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.holdObservation = proto.EvMemoryOOMKill
	f.mu.Unlock()
	appendEvent(t, f, proto.EvMemoryOOMKill, map[string]any{"count": 2})
	tailToEnd(f)
	f.waitHeld(t)
	// Queued behind the held report.
	appendEvent(t, f, proto.EvMemoryOOMKill, map[string]any{"count": 3})
	tailToEnd(f)
	f.p.mu.Lock()
	pending := len(f.p.oomPending)
	f.p.mu.Unlock()
	if pending != 1 {
		t.Fatalf("%d pending behind the held report, want 1", pending)
	}
	f.nackHeld()
	waitFor(t, "delivery to end", func() bool {
		f.p.mu.Lock()
		defer f.p.mu.Unlock()
		return !f.p.oomSending && len(f.p.oomPending) == 0
	})
	time.Sleep(50 * time.Millisecond)
	f.mu.Lock()
	held := len(f.held)
	f.mu.Unlock()
	if evs, _ := f.oomKillReports(); len(evs) != 0 || held != 0 {
		t.Fatalf("after the stale nack: reports %+v, %d held", evs, held)
	}
	if n := f.oomKillsSaved(t); n != 0 {
		t.Fatalf("saved %d", n)
	}
}

// A new placement of the Run counts its kills from zero: what an earlier
// epoch reported does not hold back the new epoch's count 1.
func TestOOMKillCountIsPerPlacement(t *testing.T) {
	f := newFinishFixture(t)
	f.p.mu.Lock()
	f.p.state.OOMKillsReported = 3
	f.p.mu.Unlock()
	if err := f.p.saveState(); err != nil {
		t.Fatal(err)
	}
	f.p.mu.Lock()
	f.p.epoch, f.p.state, f.p.oomKills = 2, nil, 0
	f.p.mu.Unlock()
	f.p.restoreState()
	path, err := f.p.outputPath(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	appendRecord(t, path, proto.EvMemoryOOMKill, map[string]any{"count": 1})
	tailToEnd(f)
	evs := f.waitOOMKills(t, 1)
	if _, epochs := f.oomKillReports(); evs[0].Data["count"] != 1.0 || epochs[0] != 2 {
		t.Fatalf("epoch 2: %+v epochs %v", evs, epochs)
	}
}
