package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"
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

func failurePolicyProject(t *testing.T, store *Store, line string) *Launch {
	t.Helper()
	ctx := context.Background()
	manifest := strings.Replace(orchestrationManifest(), "checkpointable = true\npreemptible = true\n", "checkpointable = true\npreemptible = true\n"+line+"\n", 1)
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

func newestTrainExecution(t *testing.T, store *Store) (id string, notBefore time.Time) {
	t.Helper()
	var after sql.NullString
	if err := store.db.QueryRow(`SELECT e.id,e.not_before FROM execution_requests e JOIN coordination_scopes s ON s.id=e.task_scope_id WHERE s.external_key='train' ORDER BY e.submitted_at DESC LIMIT 1`).Scan(&id, &after); err != nil {
		t.Fatal(err)
	}
	if after.Valid {
		notBefore, _ = time.Parse(time.RFC3339Nano, after.String)
	}
	return id, notBefore
}

func taskResult(t *testing.T, store *Store, name string) map[string]any {
	t.Helper()
	var body sql.NullString
	if err := store.db.QueryRow(`SELECT result_json FROM orchestration_tasks WHERE name=$1`, name).Scan(&body); err != nil {
		t.Fatal(err)
	}
	out := map[string]any{}
	if body.Valid {
		_ = json.Unmarshal([]byte(body.String), &out)
	}
	return out
}

func TestOnFailureWaitsItsBackoffAndEndsAtItsTotal(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failurePolicyProject(t, store, `on_failure = { backoff = "1m", max_backoff = "3m", max_total = 2, ignore_exit_codes = [2] }`)
	publishCheckpoint(t, store, train, "/srv/ckpt/step-200")
	for i, wait := range []time.Duration{time.Minute, 2 * time.Minute} {
		finishLaunch(t, store, train, 1)
		if state := projectTasks(t, store, "orchestrated")["train"].State; state == "failed" {
			t.Fatalf("failed at failure %d: %v", i+1, taskResult(t, store, "train"))
		}
		id, after := newestTrainExecution(t, store)
		if left := time.Until(after); left < wait-30*time.Second || left > wait+30*time.Second {
			t.Fatalf("failure %d: the continuation waits until %s (%s), want about %s", i+1, after, left, wait)
		}
		if got := reserveOn(t, store, "executor"); got != nil {
			t.Fatalf("failure %d: launched before its backoff ended", i+1)
		}
		if _, err := store.testExec(`UPDATE execution_requests SET not_before=NULL WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
		train = launchNext(t, store)
	}
	finishLaunch(t, store, train, 1)
	if state := projectTasks(t, store, "orchestrated")["train"].State; state != "failed" {
		t.Fatalf("train %s past max_total", state)
	}
	if why, _ := taskResult(t, store, "train")["not_continued"].(string); !strings.Contains(why, "max_total") {
		t.Fatalf("why it ended: %q", why)
	}
	ctx := context.Background()
	if _, err := store.RerunTaskWith(ctx, "orchestrated", "train", "tester", "after-max-total", RerunOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	rerun := launchNext(t, store)
	publishCheckpoint(t, store, rerun, "/srv/ckpt/step-50")
	finishLaunch(t, store, rerun, 1)
	if state := projectTasks(t, store, "orchestrated")["train"].State; state == "failed" {
		t.Fatalf("a rerun's first failure ended it for the failures before the rerun: %v", taskResult(t, store, "train"))
	}
}

func TestOnFailureEndsAtAnExitCodeItIgnores(t *testing.T) {
	for _, c := range []struct {
		line string
		exit int
		want string
	}{
		{`on_failure = { ignore_exit_codes = [2] }`, 2, "ignore_exit_codes"},
		{`on_failure = { exit_codes = [1, 134] }`, 3, "exit_codes"},
		{`on_failure = { ignore_exit_codes = [75] }`, tryAgainExit, "ignore_exit_codes"},
	} {
		store := openCoordinationStore(t)
		setupSchedulerInventory(t, store)
		train := failurePolicyProject(t, store, c.line)
		publishCheckpoint(t, store, train, "/srv/ckpt/step-200")
		finishLaunch(t, store, train, c.exit)
		if state := projectTasks(t, store, "orchestrated")["train"].State; state != "failed" {
			t.Fatalf("%s, exit %d: train %s", c.line, c.exit, state)
		}
		if why, _ := taskResult(t, store, "train")["not_continued"].(string); !strings.Contains(why, c.want) {
			t.Fatalf("%s, exit %d: why it ended: %q", c.line, c.exit, why)
		}
	}
}

func TestATasksFailurePolicyIsChangedByApplyingItAgain(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	train := failureProject(t, store, "")
	publishCheckpoint(t, store, train, "/srv/ckpt/step-200")
	changed := strings.Replace(orchestrationManifest(), "checkpointable = true\npreemptible = true\n", "checkpointable = true\npreemptible = true\non_failure = { max_without_progress = 2 }\n", 1)
	applied, err := store.ApplyProject(ctx, projectSpec(t, changed))
	if err != nil || len(applied.OnFailure) != 1 || applied.OnFailure[0] != "train" || len(applied.Created) != 0 {
		t.Fatalf("applied %+v %v", applied, err)
	}
	if again, err := store.ApplyProject(ctx, projectSpec(t, changed)); err != nil || len(again.OnFailure) != 0 {
		t.Fatalf("applied again %+v %v", again, err)
	}
	finishLaunch(t, store, train, 1)
	if state := projectTasks(t, store, "orchestrated")["train"].State; state == "failed" {
		t.Fatalf("failed with the on_failure applied since: %v", taskResult(t, store, "train"))
	}
	if got := trainExecutions(t, store); got[0].reason != "failure_continuation" || got[0].continuation != "/srv/ckpt/step-200" {
		t.Fatalf("executions %+v", got)
	}
	other := strings.Replace(changed, `argv = ["python", "train.py"]`, `argv = ["python", "train2.py"]`, 1)
	if other != changed {
		if _, err := store.ApplyProject(ctx, projectSpec(t, other)); err == nil {
			t.Fatal("a change beyond what to do on failure was taken for one")
		}
	}
}
