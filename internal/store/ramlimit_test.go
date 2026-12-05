package store

import (
	"context"
	"strings"
	"testing"
)

func endOverItsRAM(t *testing.T, store *Store, launch *Launch) {
	t.Helper()
	ctx := context.Background()
	epoch := launch.Lease.CoordinationEpoch
	if err := store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, -1, RAMExceededSignal); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err := store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
}

func TestATaskOverItsRAMFailsWithoutContinuingFromItsCheckpoint(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failureProject(t, store, "2")
	publishCheckpoint(t, store, train, "/srv/ckpt/step-200")
	endOverItsRAM(t, store, train)
	task := projectTasks(t, store, "orchestrated")["train"]
	if task.State != "failed" || !strings.Contains(string(task.Result), "more RAM than it declared") {
		t.Fatalf("train %s %s", task.State, task.Result)
	}
	if got := trainExecutions(t, store); len(got) != 1 {
		t.Fatalf("planned again: %+v", got)
	}
}

func TestAPersistentTaskOverItsRAMIsNotStartedAgain(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	persistentExecutions(t, store)
	first := startNextPersistent(t, store)
	endOverItsRAM(t, store, first)
	reasons, state, result := persistentExecutions(t, store)
	if len(reasons) != 1 || state != "failed" || !strings.Contains(result, "more RAM than it declared") {
		t.Fatalf("after it went over its RAM: %v %s %s", reasons, state, result)
	}
}
