package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
)

func rerunAfterCheckpoint(t *testing.T, store *Store, declaration, from string) *Launch {
	t.Helper()
	ctx := context.Background()
	manifest := strings.Replace(orchestrationManifest(), "checkpointable = true\npreemptible = true\n", "checkpointable = true\npreemptible = true\n"+declaration+"\n", 1)
	if _, err := store.ApplyProject(ctx, projectSpec(t, manifest)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, launchNext(t, store), 0)
	projectTasks(t, store, "orchestrated")
	first := launchNext(t, store)
	publishCheckpoint(t, store, first, "/srv/ckpt/before-the-rerun")
	finishLaunch(t, store, first, 1)
	projectTasks(t, store, "orchestrated")
	if state, _ := trainOutcome(t, store); state != "failed" {
		t.Fatalf("train %s after its first run failed", state)
	}
	if _, err := store.RerunTaskWith(ctx, "orchestrated", "train", "tester", "", RerunOptions{FromCheckpoint: from}); err != nil {
		t.Fatal(err)
	}
	projectTasks(t, store, "orchestrated")
	return launchNext(t, store)
}

func trainOutcome(t *testing.T, store *Store) (string, string) {
	t.Helper()
	var state string
	var result sql.NullString
	if err := store.db.QueryRow(`SELECT state,result_json FROM orchestration_tasks WHERE name='train'`).Scan(&state, &result); err != nil {
		t.Fatal(err)
	}
	var body struct {
		Reason string `json:"reason"`
	}
	_ = json.Unmarshal([]byte(result.String), &body)
	return state, body.Reason
}

func TestARerunThatFailsBeforeItsFirstCheckpointDoesNotGoOnFromOneTakenBeforeIt(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	rerun := rerunAfterCheckpoint(t, store, "", "")
	finishLaunch(t, store, rerun, tryAgainExit)
	projectTasks(t, store, "orchestrated")
	if got := trainExecutions(t, store); got[0].reason == "failure_continuation" || got[0].continuation == "/srv/ckpt/before-the-rerun" {
		t.Fatalf("a rerun afresh went on from a checkpoint taken before it: executions %+v", got)
	}
}

func TestARerunGoesOnFromACheckpointItPublished(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	rerun := rerunAfterCheckpoint(t, store, "", "")
	publishCheckpoint(t, store, rerun, "/srv/ckpt/the-reruns-own")
	finishLaunch(t, store, rerun, tryAgainExit)
	projectTasks(t, store, "orchestrated")
	if got := trainExecutions(t, store); got[0].reason != "failure_continuation" || got[0].continuation != "/srv/ckpt/the-reruns-own" {
		t.Fatalf("executions %+v", got)
	}
}

func TestARerunFromACheckpointMayGoOnFromIt(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	manifest := orchestrationManifest()
	if _, err := store.ApplyProject(ctx, projectSpec(t, manifest)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, launchNext(t, store), 0)
	projectTasks(t, store, "orchestrated")
	first := launchNext(t, store)
	publishCheckpoint(t, store, first, "/srv/ckpt/before-the-rerun")
	finishLaunch(t, store, first, 1)
	projectTasks(t, store, "orchestrated")
	var scope string
	if err := store.db.QueryRow(`SELECT task_scope_id FROM orchestration_tasks WHERE name='train'`).Scan(&scope); err != nil {
		t.Fatal(err)
	}
	picked := func() string {
		t.Helper()
		cp, _, err := sinceStartCheckpointTx(ctx, store.db, scope)
		if err != nil {
			t.Fatal(err)
		}
		return cp.ref
	}
	if got := picked(); got != "/srv/ckpt/before-the-rerun" {
		t.Fatalf("before any rerun: %q", got)
	}
	if _, err := store.RerunTaskWith(ctx, "orchestrated", "train", "tester", "", RerunOptions{FromCheckpoint: "latest"}); err != nil {
		t.Fatal(err)
	}
	projectTasks(t, store, "orchestrated")
	if got := picked(); got != "/srv/ckpt/before-the-rerun" {
		t.Fatalf("after a rerun from that checkpoint: %q", got)
	}
}

func TestARerunLostBeforeItsFirstCheckpointDoesNotGoOnFromOneTakenBeforeIt(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	rerunAfterCheckpoint(t, store, "continue_after_loss = true", "")
	if n, err := store.MarkExecutorUnknown(ctx, "executor"); err != nil || n != 1 {
		t.Fatalf("mark unknown: %d %v", n, err)
	}
	refreshSchedulerGPU(t, store)
	if err := store.ReconcileResource(ctx, "gpu-0", true); err != nil {
		t.Fatal(err)
	}
	projectTasks(t, store, "orchestrated")
	got := trainExecutions(t, store)
	if state, reason := trainOutcome(t, store); state != "blocked" || reason != "attempt identity lost; no checkpoint to continue from" || got[0].reason != "rerun" {
		t.Fatalf("train %s %q after a rerun afresh was lost, executions %+v", state, reason, got)
	}
}
