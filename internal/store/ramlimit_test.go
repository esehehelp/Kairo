package store

import (
	"context"
	"strings"
	"testing"
)

func endOutOfMemory(t *testing.T, store *Store, launch *Launch, held int64) {
	t.Helper()
	ctx := context.Background()
	if err := store.RecordAttemptUsage(ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &held}); err != nil {
		t.Fatal(err)
	}
	epoch := launch.Lease.CoordinationEpoch
	if err := store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, -1, RAMExceededSignal); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err := store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
}

func TestARunThatRanOutOfMemoryGoesOnFromItsCheckpointWhereThereIsRoomForWhatItHeld(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failureProject(t, store, "")
	publishCheckpoint(t, store, train, "/srv/ckpt/step-200")
	roomRAMNode(t, store, 8<<30)
	endOutOfMemory(t, store, train, 9<<30)
	if task := projectTasks(t, store, "orchestrated")["train"]; task.State == "failed" {
		t.Fatalf("train failed: %s", task.Result)
	}
	got := trainExecutions(t, store)
	if len(got) != 2 || got[0].reason != "oom_restart" || got[0].continuation != "/srv/ckpt/step-200" {
		t.Fatalf("train executions: %+v", got)
	}
	var peak int64
	if err := store.db.QueryRow(`SELECT (trigger_json::jsonb->>'ram_peak_bytes')::bigint FROM orchestration_decisions WHERE reason='oom_restart'`).Scan(&peak); err != nil || peak != 9<<30 {
		t.Fatalf("the peak it ran out of memory at: %d %v", peak, err)
	}
	c := &planCluster{t: t, store: store, ctx: context.Background()}
	if r := c.reserve("executor"); r != nil {
		t.Fatalf("reserved %s on 8 GiB free", r.Execution.ClientRequestID)
	}
	var waiting string
	if err := store.db.QueryRow(`SELECT e.id FROM execution_requests e WHERE e.state='waiting'`).Scan(&waiting); err != nil {
		t.Fatal(err)
	}
	if w := c.wait(waiting); w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "11.8 GiB ram needed (it ran out of memory at 9.0 GiB, and a margin), 8.0 GiB free") {
		t.Fatalf("train waits for %+v", w)
	}
	roomObserveRAM(t, store, 15<<30)
	if r := c.reserve("executor"); r == nil {
		t.Fatal("not reserved once there is room for what it held")
	}
}

func TestAPersistentTaskThatRanOutOfMemoryStartsAgainUntilItDoesSoFiveTimesInARow(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	persistentExecutions(t, store)
	for i := 1; i <= oomRestartsInARow; i++ {
		endOutOfMemory(t, store, startNextPersistent(t, store), 1<<30)
		reasons, state, result := persistentExecutions(t, store)
		if i < oomRestartsInARow && (len(reasons) != i+1 || reasons[i] != "oom_restart" || state == "failed") {
			t.Fatalf("after running out of memory %d times: %v %s %s", i, reasons, state, result)
		}
		if i == oomRestartsInARow && (len(reasons) != i || state != "failed" || !strings.Contains(result, "ran out of memory 5 times in a row")) {
			t.Fatalf("after running out of memory %d times: %v %s %s", i, reasons, state, result)
		}
	}
}

func TestARunThatRanOutOfMemoryHoldingMoreThanAnyNodeHasFails(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failureProject(t, store, "")
	roomRAMNode(t, store, 15<<30)
	endOutOfMemory(t, store, train, 14<<30)
	task := projectTasks(t, store, "orchestrated")["train"]
	if task.State != "failed" || !strings.Contains(string(task.Result), "needs 18.0 GiB, more than any node has (the most is 16.0 GiB, on node)") {
		t.Fatalf("train %s %s", task.State, task.Result)
	}
	if got := trainExecutions(t, store); len(got) != 1 {
		t.Fatalf("planned again: %+v", got)
	}
}
