package store

import (
	"testing"
)

func TestPassesWithOneExecutionThatCannotBePlacedTakeNoWriterLock(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 8000, 32, 100)
	held := planSpec("held", "p", 1)
	held.Checkpointable, held.Preemptible = false, false
	c.submit(held)
	if got := c.start("exec-a"); got == nil || got.Execution.ID == "" {
		t.Fatalf("started %+v", got)
	}
	waiting := c.submit(planSpec("waiting", "q", 1))
	for range 2 {
		if r := c.reserve("exec-a"); r != nil {
			t.Fatalf("reserved %+v", r)
		}
		if ids, err := c.store.EnsureRoomAll(c.ctx); err != nil || len(ids) != 0 {
			t.Fatalf("room made: %v %v", ids, err)
		}
	}
	var reason string
	if err := c.store.db.QueryRow(`SELECT reason_code FROM admission_waits WHERE execution_id=$1`, waiting.ID).Scan(&reason); err != nil || reason == "" {
		t.Fatalf("wait not recorded: %q %v", reason, err)
	}
	for name, pass := range map[string]func(){
		"reserve-next": func() {
			if r := c.reserve("exec-a"); r != nil {
				t.Fatalf("reserved %+v", r)
			}
		},
		"room": func() {
			if _, err := c.store.EnsureRoomAll(c.ctx); err != nil {
				t.Fatal(err)
			}
		},
	} {
		c.store.WriterLockHolds()
		pass()
		if holds, _ := c.store.WriterLockHolds(); len(holds) != 0 {
			t.Errorf("a %s pass that changed nothing took the writer lock: %+v", name, holds)
		}
	}
}
