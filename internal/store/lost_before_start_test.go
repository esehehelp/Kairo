package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
)

func lostBeforeStartProject(t *testing.T, store *Store) {
	t.Helper()
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, orchestrationManifest())); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, launchNext(t, store), 0)
	projectTasks(t, store, "orchestrated")
}

func loseExecutor(t *testing.T, store *Store) string {
	t.Helper()
	ctx := context.Background()
	if stale, _, err := store.ReregisterExecutor(ctx, "executor", nil); err != nil || stale != 1 {
		t.Fatalf("stale %d %v", stale, err)
	}
	return projectTasks(t, store, "orchestrated")["train"].State
}

func trainResult(t *testing.T, store *Store) (string, string) {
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

func TestAnAttemptLostBeforeItsProcessStartedRunsAgainOnceItsLeaseIsReleased(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	lostBeforeStartProject(t, store)
	for i := 1; i <= lostRestartsInARow; i++ {
		authorizeNext(t, store)
		if state := loseExecutor(t, store); state != "running" {
			t.Fatalf("train %s while its lost attempt's lease is stale (%d)", state, i)
		}
		if got := trainExecutions(t, store); len(got) != i {
			t.Fatalf("planned again before the lease was released: %+v", got)
		}
		refreshSchedulerGPU(t, store)
		if n, err := store.ReconcileSafeStaleLeases(ctx); err != nil || n != 1 {
			t.Fatalf("released %d %v", n, err)
		}
		if state := projectTasks(t, store, "orchestrated")["train"].State; state != "running" && state != "pending" {
			t.Fatalf("train %s after the release (%d)", state, i)
		}
		if got := trainExecutions(t, store); len(got) != i+1 || got[0].reason != "launch_restart" {
			t.Fatalf("executions %+v", got)
		}
	}
	authorizeNext(t, store)
	loseExecutor(t, store)
	refreshSchedulerGPU(t, store)
	if n, err := store.ReconcileSafeStaleLeases(ctx); err != nil || n != 1 {
		t.Fatalf("released %d %v", n, err)
	}
	projectTasks(t, store, "orchestrated")
	if state, reason := trainResult(t, store); state != "blocked" || reason != "attempt identity lost" {
		t.Fatalf("train %s %q after %d losses before start in a row", state, reason, lostRestartsInARow+1)
	}
}

func TestAnAttemptLostAfterItsProcessStartedIsStillBlocked(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	lostBeforeStartProject(t, store)
	launchNext(t, store)
	loseExecutor(t, store)
	if state, reason := trainResult(t, store); state != "blocked" || reason != "attempt identity lost" {
		t.Fatalf("train %s %q", state, reason)
	}
	refreshSchedulerGPU(t, store)
	if err := store.ReconcileResource(ctx, "gpu-0", true); err != nil {
		t.Fatal(err)
	}
	projectTasks(t, store, "orchestrated")
	if got := trainExecutions(t, store); len(got) != 1 {
		t.Fatalf("executions %+v", got)
	}
}
