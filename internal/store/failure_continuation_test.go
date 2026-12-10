package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func failureProject(t *testing.T, store *Store, continueAfterFailure string) *Launch {
	t.Helper()
	ctx := context.Background()
	manifest := orchestrationManifest()
	if continueAfterFailure != "" {
		manifest = strings.Replace(manifest, "checkpointable = true\npreemptible = true\n", "checkpointable = true\npreemptible = true\ncontinue_after_failure = "+continueAfterFailure+"\n", 1)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, manifest)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, launchNext(t, store), 0)
	projectTasks(t, store, "orchestrated")
	return launchNext(t, store)
}

func publishCheckpoint(t *testing.T, store *Store, launch *Launch, ref string) {
	t.Helper()
	ctx := context.Background()
	asked, err := store.CheckpointTask(ctx, "orchestrated", "train", "tester")
	if err != nil || len(asked.Commands) != 1 {
		t.Fatalf("checkpoint: %+v %v", asked, err)
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, asked.Commands[0], phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, asked.Commands[0], "checkpointed", json.RawMessage(`{"continuation_ref":"`+ref+`"}`)); err != nil {
		t.Fatal(err)
	}
}

func TestAFailedTaskContinuesFromItsLatestCheckpointUntilItStopsProgressing(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failureProject(t, store, "2")
	run := train.RunID
	publishCheckpoint(t, store, train, "/srv/ckpt/step-200")
	fail := func(launch *Launch) string {
		t.Helper()
		finishLaunch(t, store, launch, 1)
		return projectTasks(t, store, "orchestrated")["train"].State
	}
	next := func(ref string) *Launch {
		t.Helper()
		got := trainExecutions(t, store)
		if got[0].reason != "failure_continuation" || got[0].continuation != ref || got[0].node != "node" {
			t.Fatalf("executions %+v", got)
		}
		launch := launchNext(t, store)
		if launch.Execution.InputContinuationRef == nil || *launch.Execution.InputContinuationRef != ref || launch.RunID != run {
			t.Fatalf("continuation %v in run %s, want %s in run %s", launch.Execution.InputContinuationRef, launch.RunID, ref, run)
		}
		return launch
	}
	if state := fail(train); state == "failed" {
		t.Fatal("failed at its first failure past a checkpoint")
	}
	second := next("/srv/ckpt/step-200")
	publishCheckpoint(t, store, second, "/srv/ckpt/step-300")
	if state := fail(second); state == "failed" {
		t.Fatal("failed although it got past its checkpoint")
	}
	third := next("/srv/ckpt/step-300")
	if state := fail(third); state == "failed" {
		t.Fatal("failed at the first failure without progress, with continue_after_failure = 2")
	}
	fourth := next("/srv/ckpt/step-300")
	if state := fail(fourth); state != "failed" {
		t.Fatalf("train %s after two failures in a row at the same checkpoint", state)
	}
	if got := trainExecutions(t, store); len(got) != 4 {
		t.Fatalf("executions after it failed: %+v", got)
	}
}

func TestAFailedTaskWithoutACheckpointOrTheDeclarationFails(t *testing.T) {
	for _, c := range []struct{ declared, ref string }{{"3", ""}, {"", "/srv/ckpt/step-200"}} {
		store := openCoordinationStore(t)
		setupSchedulerInventory(t, store)
		train := failureProject(t, store, c.declared)
		if c.ref != "" {
			publishCheckpoint(t, store, train, c.ref)
		}
		finishLaunch(t, store, train, 1)
		if state := projectTasks(t, store, "orchestrated")["train"].State; state != "failed" {
			t.Fatalf("continue_after_failure %q, checkpoint %q: train %s", c.declared, c.ref, state)
		}
	}
}

func TestATaskThatExitsAskingToBeTriedAgainIsRunAgainThreeTimesInARow(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failureProject(t, store, "")
	for i := 1; i <= tryAgainsInARow; i++ {
		finishLaunch(t, store, train, tryAgainExit)
		if state := projectTasks(t, store, "orchestrated")["train"].State; state == "failed" {
			t.Fatalf("failed at exit %d (%d)", tryAgainExit, i)
		}
		if got := trainExecutions(t, store); got[0].reason != "launch_restart" || len(got) != i+1 {
			t.Fatalf("executions %+v", got)
		}
		train = launchNext(t, store)
	}
	finishLaunch(t, store, train, tryAgainExit)
	if state := projectTasks(t, store, "orchestrated")["train"].State; state != "failed" {
		t.Fatalf("train %s after exit %d %d times in a row", state, tryAgainExit, tryAgainsInARow+1)
	}
}

func TestATaskThatExitsAskingToBeTriedAgainGoesOnFromItsLatestCheckpoint(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failureProject(t, store, "")
	run := train.RunID
	publishCheckpoint(t, store, train, "/srv/ckpt/step-200")
	finishLaunch(t, store, train, tryAgainExit)
	if state := projectTasks(t, store, "orchestrated")["train"].State; state == "failed" {
		t.Fatalf("failed at exit %d past a checkpoint", tryAgainExit)
	}
	if got := trainExecutions(t, store); got[0].reason != "failure_continuation" || got[0].continuation != "/srv/ckpt/step-200" {
		t.Fatalf("executions %+v", got)
	}
	second := launchNext(t, store)
	if second.Execution.InputContinuationRef == nil || *second.Execution.InputContinuationRef != "/srv/ckpt/step-200" || second.RunID != run {
		t.Fatalf("continuation %v in run %s, want the checkpoint in run %s", second.Execution.InputContinuationRef, second.RunID, run)
	}
}
