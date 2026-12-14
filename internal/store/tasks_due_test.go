package store

import (
	"context"
	"testing"
	"time"
)

func TestProjectTasksAreReconciledOnANewEventOrEveryTenSecondsWithout(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	store.SetPassThrottle(2 * time.Second)
	if due, err := store.tasksDue(ctx); err != nil || !due {
		t.Fatalf("first run: %v %v", due, err)
	}
	store.lastTasks.Store(time.Now().Add(-3 * time.Second).UnixNano())
	if due, err := store.tasksDue(ctx); err != nil || due {
		t.Fatalf("3 s after the last run with no new event: %v %v", due, err)
	}
	store.lastTasks.Store(time.Now().Add(-11 * time.Second).UnixNano())
	if due, err := store.tasksDue(ctx); err != nil || !due {
		t.Fatalf("11 s after the last run: %v %v", due, err)
	}
	if _, err := store.testExec(`INSERT INTO coordination_events(event_type,aggregate_type,aggregate_id,payload_json,created_at) VALUES('execution_terminal','execution','exe_x','{}',$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if due, err := store.tasksDue(ctx); err != nil || !due {
		t.Fatalf("right after a new event: %v %v", due, err)
	}
}
