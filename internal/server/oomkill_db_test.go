package server

import (
	"testing"

	"github.com/marcioapm/lux/internal/proto"
)

// memory.oom_kill is recorded on the Run with its placement's epoch and
// data as the runner sent them; it stops nothing.
func TestMemoryOOMKillIsAnEventNotAStop(t *testing.T) {
	s, ctx, _ := stageFixture(t)
	execSQL(t, s, ctx, `UPDATE placements SET state = 'running' WHERE run_id = $1`, r1)
	execSQL(t, s, ctx, `UPDATE runs SET state = 'running' WHERE id = $1`, r1)
	ev := proto.RunEvent{Type: proto.EvMemoryOOMKill, Data: map[string]any{"count": 2, "limitBytes": 8116629504}}
	if reply := s.handleReport(ctx, "h1", proto.Frame{Type: proto.MsgRunEvent, RunID: r1, Epoch: 1, Data: proto.Marshal(ev)}); reply.Type != proto.MsgAck {
		t.Fatalf("report: %s %s", reply.Type, reply.Data)
	}
	events, err := s.events(ctx, "t1", r1, 0)
	if err != nil {
		t.Fatal(err)
	}
	var got []Event
	for _, e := range events {
		if e.Type == proto.EvMemoryOOMKill {
			got = append(got, e)
		}
	}
	if len(got) != 1 || got[0].Epoch == nil || *got[0].Epoch != 1 ||
		got[0].Data["count"] != 2.0 || got[0].Data["limitBytes"] != 8116629504.0 || len(got[0].Data) != 2 {
		t.Fatalf("%s events %+v", proto.EvMemoryOOMKill, got)
	}
	var stop, state string
	systemScan(t, s, `SELECT coalesce(p.stop_reason, ''), r.state FROM placements p JOIN runs r ON r.id = p.run_id WHERE p.run_id = $1`, []any{r1}, &stop, &state)
	if stop != "" || state != StateRunning {
		t.Fatalf("placement stop %q, Run %s; want none and running", stop, state)
	}
	if n := queryOne[int](t, s, `SELECT count(*) FROM host_messages WHERE run_id = $1`, r1); n != 0 {
		t.Fatalf("%d host messages queued, want none", n)
	}
	// An older epoch's is refused as stale, like its other events.
	execSQL(t, s, ctx, `UPDATE runs SET current_epoch = 2 WHERE id = $1`, r1)
	if reply := s.handleReport(ctx, "h1", proto.Frame{Type: proto.MsgRunEvent, RunID: r1, Epoch: 1, Data: proto.Marshal(ev)}); reply.Type != proto.MsgNack {
		t.Fatalf("stale report: %s %s", reply.Type, reply.Data)
	}
}
