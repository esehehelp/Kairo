package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const persistentManifest = `schema_version = 1
[project]
name = "infer"
[[tasks]]
name = "serve"
queue = "serve"
depends_on = []
policy = "Persistent@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "serve.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
`

// startNextPersistent reserves the next execution on the scheduler
// inventory's executor and runs it.
func startNextPersistent(t *testing.T, store *Store) *Launch {
	t.Helper()
	c := &planCluster{t: t, store: store, ctx: context.Background()}
	return c.start("executor")
}

// endPersistent records launch's attempt exited (exitCode) and quiesced.
func endPersistent(t *testing.T, store *Store, launch *Launch, exitCode int) {
	t.Helper()
	ctx := context.Background()
	epoch := launch.Lease.CoordinationEpoch
	if err := store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, exitCode, ""); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err := store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
}

// persistentExecutions are the reasons of the task's executions, in order,
// and its state.
func persistentExecutions(t *testing.T, store *Store) ([]string, string, string) {
	t.Helper()
	ctx := context.Background()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := store.GetProjectStatus(ctx, "infer")
	if err != nil || len(status.Tasks) != 1 {
		t.Fatalf("status: %+v %v", status, err)
	}
	var reasons []string
	for _, e := range status.Tasks[0].Executions {
		reasons = append(reasons, e.Reason)
	}
	return reasons, status.Tasks[0].State, string(status.Tasks[0].Result)
}

// A persistent task runs again whenever its execution ended: at once after
// a kill, after a delay when it ended by itself soon after it started, and
// not after a forced pause.
func TestAPersistentTaskStartsAgainWheneverItEnds(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	if reasons, _, _ := persistentExecutions(t, store); len(reasons) != 1 || reasons[0] != "initial" {
		t.Fatalf("executions %v", reasons)
	}
	first := startNextPersistent(t, store)
	if !first.Execution.Persistent {
		t.Fatalf("the execution is not persistent: %+v", first.Execution)
	}
	// killed (for room, say): it runs again at once
	if err := store.killPersistent(ctx, first.Attempt.ID, first.Execution.ID, "test"); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkQuarantineTerminated(ctx, first.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, first, 143)
	if reasons, _, _ := persistentExecutions(t, store); len(reasons) != 2 || reasons[1] != "persistent_restart" {
		t.Fatalf("after a kill: %v", reasons)
	}
	// it ends by itself at once: it runs again after a delay
	second := startNextPersistent(t, store)
	endPersistent(t, store, second, 1)
	reasons, state, result := persistentExecutions(t, store)
	if len(reasons) != 2 || state != "pending" || !strings.Contains(result, "started again from") {
		t.Fatalf("right after it ended by itself: %v %s %s", reasons, state, result)
	}
	if _, err := store.testExec(`UPDATE execution_requests SET terminal_at=$1 WHERE id=$2`, time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano), second.Execution.ID); err != nil {
		t.Fatal(err)
	}
	if reasons, _, _ := persistentExecutions(t, store); len(reasons) != 3 || reasons[2] != "persistent_restart" {
		t.Fatalf("after the delay: %v", reasons)
	}
	// a forced pause stops it for good
	third := startNextPersistent(t, store)
	scopes, err := store.GetScopeByPath(ctx, ScopePath{Project: "infer", Queue: "serve", Task: "serve"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.ForcePauseScope(ctx, scopes.Task.ID, "operator", "stop-serve", ForceStopSpec{GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if err = store.ReconcilePauseOperations(ctx, true); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, third, 137)
	if reasons, state, _ := persistentExecutions(t, store); len(reasons) != 3 || state != "stopped" {
		t.Fatalf("after a forced pause: %v %s", reasons, state)
	}
}

// The delay before a persistent task that keeps ending soon after it
// started runs again doubles with each such end in a row, up to a bound;
// ends Kairo caused do not count.
func TestPersistentRestartDelayGrows(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	var scopeID string
	delay := func() time.Duration {
		t.Helper()
		tx, err := store.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if scopeID == "" {
			if err := tx.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE name='serve'`).Scan(&scopeID); err != nil {
				t.Fatal(err)
			}
		}
		d, _, err := persistentRestartDelayTx(ctx, tx, scopeID)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	if d := delay(); d != 0 {
		t.Fatalf("before any end: %s", d)
	}
	want := []time.Duration{persistentFirstDelay, 2 * persistentFirstDelay, 4 * persistentFirstDelay}
	for i, w := range want {
		persistentExecutions(t, store)
		launch := startNextPersistent(t, store)
		endPersistent(t, store, launch, 1)
		if d := delay(); d != w {
			t.Fatalf("after %d short runs: %s, want %s", i+1, d, w)
		}
		if _, err := store.testExec(`UPDATE execution_requests SET terminal_at=$1 WHERE id=$2`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), launch.Execution.ID); err != nil {
			t.Fatal(err)
		}
	}
	// killed: no delay, whatever came before
	persistentExecutions(t, store)
	launch := startNextPersistent(t, store)
	if err := store.killPersistent(ctx, launch.Attempt.ID, launch.Execution.ID, "test"); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, launch, 143)
	if d := delay(); d != 0 {
		t.Fatalf("after a kill: %s", d)
	}
}

// A pause kills a running persistent execution (it may be killed at any
// time) instead of waiting for a suspend it cannot do; its task runs again
// once the gate opens.
func TestAPauseKillsAPersistentExecution(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	persistentExecutions(t, store)
	launch := startNextPersistent(t, store)
	scopes, err := store.GetScopeByPath(ctx, ScopePath{Project: "infer"})
	if err != nil {
		t.Fatal(err)
	}
	operation, err := store.PauseScope(ctx, scopes.Project.ID, "operator", "pause-serve")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ReconcilePauseOperations(ctx, true); err != nil {
		t.Fatal(err)
	}
	terminations, err := store.ListQuarantineTerminations(ctx, "executor")
	if err != nil || len(terminations) != 1 || terminations[0].AttemptID != launch.Attempt.ID {
		t.Fatalf("terminations %+v %v", terminations, err)
	}
	if operation, err = store.GetPauseOperation(ctx, operation.ID); err != nil || operation.State == "blocked" {
		t.Fatalf("operation %+v %v", operation, err)
	}
	if err = store.MarkQuarantineTerminated(ctx, launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, launch, 143)
	if reasons, _, _ := persistentExecutions(t, store); len(reasons) != 2 || reasons[1] != "persistent_restart" {
		t.Fatalf("after the kill: %v", reasons)
	}
	if r, err := store.ReserveNext(ctx, "executor"); err != nil || r != nil {
		t.Fatalf("reserved behind a closed gate: %+v %v", r, err)
	}
}

// A task declared with a priority, as Kairo stored it then, is the same
// task once read as now: an apply of its declaration without the priority
// keeps it.
func TestApplyKeepsATaskDeclaredWithAPriority(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	source := orchestrationManifest()
	if _, err := store.ApplyProject(ctx, projectSpec(t, source)); err != nil {
		t.Fatal(err)
	}
	// as stored before: the priority in the task, its digest of that
	if _, err := store.testExec(`UPDATE orchestration_tasks SET spec_json=replace(spec_json,'"cwd":"/work"','"cwd":"/work","priority":3'),spec_digest='old',declared_digest=NULL`); err != nil {
		t.Fatal(err)
	}
	applied, err := store.ApplyProject(ctx, projectSpec(t, source))
	if err != nil || applied.Unchanged != 2 || len(applied.Created) != 0 {
		t.Fatalf("apply: %+v %v", applied, err)
	}
	var stale int
	if err = store.db.QueryRow(`SELECT COUNT(*) FROM orchestration_tasks WHERE spec_digest='old' OR spec_json LIKE '%priority%'`).Scan(&stale); err != nil || stale != 0 {
		t.Fatalf("%d tasks keep the old record (%v)", stale, err)
	}
}

// An agent older than 335ad62 sends a reservation's execution back with its
// priority to have its launch authorized: the strict decoding of the agent
// API takes it.
func TestAnOlderAgentsReservationStillDecodes(t *testing.T) {
	dec := json.NewDecoder(strings.NewReader(`{"execution":{"id":"exe_1","priority":-300,"checkpointable":true}}`))
	dec.DisallowUnknownFields()
	var r Reservation
	if err := dec.Decode(&r); err != nil || r.Execution.ID != "exe_1" {
		t.Fatalf("decode: %+v %v", r, err)
	}
	if body, _ := json.Marshal(ExecutionRequest{ID: "exe_1"}); strings.Contains(string(body), "priority") {
		t.Fatalf("priority sent: %s", body)
	}
}
