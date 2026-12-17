package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/data"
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

func startNextPersistent(t *testing.T, store *Store) *Launch {
	t.Helper()
	c := &planCluster{t: t, store: store, ctx: context.Background()}
	return c.start("executor")
}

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
	if err := store.killPersistent(ctx, first.Attempt.ID, first.Execution.ID, "", "test", ""); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkQuarantineTerminated(ctx, first.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, first, 143)
	if reasons, _, _ := persistentExecutions(t, store); len(reasons) != 2 || reasons[1] != "persistent_restart" {
		t.Fatalf("after a kill: %v", reasons)
	}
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
	third := startNextPersistent(t, store)
	scopes, err := store.GetScopeByPath(ctx, ScopePath{Project: "infer", Queue: "serve", Task: "serve"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.ForcePauseScope(ctx, scopes.Task.ID, "operator", "stop-serve", ForceStopSpec{GraceSeconds: 1}); !errors.Is(err, ErrTaskConflict) || !strings.Contains(err.Error(), "a persistent task is not paused") {
		t.Fatalf("a forced pause of a persistent task: %v", err)
	}
	if _, err = store.PauseScope(ctx, scopes.Task.ID, "operator", "pause-serve"); !errors.Is(err, ErrTaskConflict) {
		t.Fatalf("a pause of a persistent task: %v", err)
	}
	if _, err = store.ResumeScope(ctx, scopes.Task.ID, "operator"); !errors.Is(err, ErrTaskConflict) {
		t.Fatalf("a resume of a persistent task: %v", err)
	}
	if dry, err := store.CancelTask(ctx, "infer", "serve", "operator", true); err != nil || len(dry.Stopping) != 1 || dry.Stopping[0] != third.Execution.ID || len(dry.Withdrawn) != 0 {
		t.Fatalf("a dry cancel of a running persistent task: %+v %v", dry, err)
	}
	cancelled, err := store.CancelTask(ctx, "infer", "serve", "operator", false)
	if err != nil || cancelled.State != "cancelled" || len(cancelled.Stopping) != 1 || cancelled.Stopping[0] != third.Execution.ID {
		t.Fatalf("a cancel of a running persistent task: %+v %v", cancelled, err)
	}
	terminations, err := store.ListQuarantineTerminations(ctx, "executor")
	if err != nil || len(terminations) != 1 || terminations[0].AttemptID != third.Attempt.ID {
		t.Fatalf("terminations %+v %v", terminations, err)
	}
	if err = store.MarkQuarantineTerminated(ctx, third.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, third, 143)
	if reasons, state, _ := persistentExecutions(t, store); len(reasons) != 3 || state != "cancelled" {
		t.Fatalf("after a cancel: %v %s", reasons, state)
	}
}

func TestAPersistentTaskLeftBehindAClosedTaskGateIsAlertedAndCancelled(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	persistentExecutions(t, store)
	scopes, err := store.GetScopeByPath(ctx, ScopePath{Project: "infer", Queue: "serve", Task: "serve"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE admission_gates SET state='closed',generation=generation+1 WHERE scope_id=$1`, scopes.Task.ID); err != nil {
		t.Fatal(err)
	}
	alerts, err := store.ControlAlerts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var found []ControlAlert
	for _, a := range alerts {
		if a.Kind == AlertPersistentPaused {
			found = append(found, a)
		}
	}
	if len(found) != 1 || found[0].Subject != "infer/serve" || !strings.Contains(found[0].Message, "kairo task cancel infer serve") {
		t.Fatalf("alerts %+v", alerts)
	}
	cancelled, err := store.CancelTask(ctx, "infer", "serve", "operator", false)
	if err != nil || len(cancelled.Withdrawn) != 1 || len(cancelled.Stopping) != 0 {
		t.Fatalf("a cancel of a waiting persistent task: %+v %v", cancelled, err)
	}
	if alerts, err = store.ControlAlerts(ctx); err != nil {
		t.Fatal(err)
	}
	for _, a := range alerts {
		if a.Kind == AlertPersistentPaused {
			t.Fatalf("still alerted after the cancel: %+v", a)
		}
	}
	rerun, err := store.RerunTaskWith(ctx, "infer", "serve", "operator", "", RerunOptions{})
	if err != nil || len(rerun.Paused) != 0 {
		t.Fatalf("a rerun of the cancelled persistent task: %+v %v", rerun, err)
	}
	var state string
	if err := store.db.QueryRow(`SELECT state FROM admission_gates WHERE scope_id=$1`, scopes.Task.ID).Scan(&state); err != nil || state != "open" {
		t.Fatalf("its task gate after the rerun: %s %v", state, err)
	}
	var opened int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM coordination_events WHERE event_type='admission_gate_opened' AND aggregate_id=$1`, scopes.Task.ID).Scan(&opened); err != nil || opened != 1 {
		t.Fatalf("%d gate openings %v", opened, err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reserveOn(t, store, "executor"); got == nil {
		t.Fatal("the persistent task not started again after its rerun")
	}
}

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
	persistentExecutions(t, store)
	launch := startNextPersistent(t, store)
	if err := store.killPersistent(ctx, launch.Attempt.ID, launch.Execution.ID, "", "test", ""); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, launch, 143)
	if d := delay(); d != 0 {
		t.Fatalf("after a kill: %s", d)
	}
	persistentExecutions(t, store)
	launch = startNextPersistent(t, store)
	if err := store.killPersistent(ctx, launch.Attempt.ID, launch.Execution.ID, yieldForRoom, roomFor+"exe_waiter (p/w)", ""); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, launch, 143)
	if d := delay(); d != roomGrace {
		t.Fatalf("after a kill for room seconds after it started: %s, want %s", d, roomGrace)
	}
	if _, err := store.testExec(`UPDATE attempts SET started_at=$1 WHERE id=$2`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if d := delay(); d != 0 {
		t.Fatalf("after a kill for room an hour after it started: %s", d)
	}
}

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

func TestApplyKeepsATaskDeclaredWithAPriority(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	source := orchestrationManifest()
	if _, err := store.ApplyProject(ctx, projectSpec(t, source)); err != nil {
		t.Fatal(err)
	}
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

func TestAPersistentTaskStartsAgainInTheSourceItRanIn(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	persistentExecutions(t, store)
	first := startNextPersistent(t, store)
	rerunIn := testSnapshot(t, store, "b")
	if _, err := store.testExec(`UPDATE execution_requests SET source_snapshot_id=$1,image_ref=$2 WHERE id=$3`, rerunIn, testImagePin, first.Execution.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.killPersistent(ctx, first.Attempt.ID, first.Execution.ID, "", "test", ""); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkQuarantineTerminated(ctx, first.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, first, 143)
	if reasons, _, _ := persistentExecutions(t, store); len(reasons) != 2 || reasons[1] != "persistent_restart" {
		t.Fatalf("after a kill: %v", reasons)
	}
	var source, image string
	if err := store.db.QueryRowContext(ctx, `SELECT COALESCE(e.source_snapshot_id,''),COALESCE(e.image_ref,'') FROM execution_requests e JOIN orchestration_task_executions te ON te.execution_id=e.id
		ORDER BY te.execution_ordinal DESC LIMIT 1`).Scan(&source, &image); err != nil {
		t.Fatal(err)
	}
	if source != rerunIn || image != testImagePin {
		t.Fatalf("restarted in %q %q, want %q %q", source, image, rerunIn, testImagePin)
	}
}

func TestAPersistentTasksOutputIsTemporalUnlessItDeclaresItDurable(t *testing.T) {
	for _, durable := range []bool{false, true} {
		t.Run(map[bool]string{false: "by default", true: "durable_outputs"}[durable], func(t *testing.T) {
			store := openCoordinationStore(t)
			setupSchedulerInventory(t, store)
			addTestDisk(t, store, "node", "/")
			declareTestStore(t, store, machine.Store{ID: "w-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "/var/kairo", Filesystem: "/"})
			ctx := context.Background()
			manifest := persistentManifest
			if durable {
				manifest = strings.Replace(manifest, "cwd = \"/work\"\n", "cwd = \"/work\"\ndurable_outputs = true\n", 1)
			}
			if _, err := store.ApplyProject(ctx, projectSpec(t, manifest)); err != nil {
				t.Fatal(err)
			}
			persistentExecutions(t, store)
			first := startNextPersistent(t, store)
			var recorded bool
			if err := store.db.QueryRow(`SELECT durable_outputs FROM execution_requests WHERE id=$1`, first.Execution.ID).Scan(&recorded); err != nil || recorded != durable {
				t.Fatalf("durable_outputs recorded %v %v, want %v", recorded, err, durable)
			}
			if _, err := store.testExec(`INSERT INTO run_outputs(run_id,store_id,executor_id,root,path,state,last_attempt_id,created_at,updated_at) VALUES($1,'w-scratch','executor','/var/kairo',$2,'active',$3,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`,
				first.RunID, "/var/kairo/outputs/"+first.RunID, first.Attempt.ID); err != nil {
				t.Fatal(err)
			}
			orders, err := store.PacksToMake(ctx, "executor")
			if err != nil {
				t.Fatal(err)
			}
			for _, o := range orders {
				if o.Kind == data.ObjectRunSnapshot && !durable {
					t.Fatalf("a run snapshot ordered of a persistent run whose outputs are not durable: %+v", o)
				}
			}
			endPersistent(t, store, first, 1)
			if _, err := store.testExec(`UPDATE execution_requests SET terminal_at=$1 WHERE id=$2`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), first.Execution.ID); err != nil {
				t.Fatal(err)
			}
			persistentExecutions(t, store)
			if orders, err = store.PacksToMake(ctx, "executor"); err != nil {
				t.Fatal(err)
			}
			var output *data.PackOrder
			for i, o := range orders {
				if o.Kind == data.ObjectOutput && o.SourceID == first.RunID {
					output = &orders[i]
				}
			}
			if output == nil || output.Identity == durable {
				t.Fatalf("output order %+v (want identity only %v) among %+v", output, !durable, orders)
			}
			var lifecycle string
			if err := store.db.QueryRow(`SELECT lifecycle FROM data_objects WHERE id=$1`, output.ObjectID).Scan(&lifecycle); err != nil || (lifecycle == data.LifecycleDurable) != durable {
				t.Fatalf("lifecycle %s %v", lifecycle, err)
			}
		})
	}
}

func TestOnlyTheLatestDurableOutputOfAPersistentTaskIsKept(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/")
	declareTestStore(t, store, machine.Store{ID: "w-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "/var/kairo", Filesystem: "/"})
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	persistentExecutions(t, store)
	var runs []string
	for i := 0; i < 4; i++ {
		launch := startNextPersistent(t, store)
		runs = append(runs, launch.Execution.ID)
		endPersistent(t, store, launch, 1)
		if _, err := store.testExec(`UPDATE execution_requests SET terminal_at=$1 WHERE id=$2`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), launch.Execution.ID); err != nil {
			t.Fatal(err)
		}
		persistentExecutions(t, store)
	}
	var project string
	if err := store.db.QueryRow(`SELECT project_scope_id FROM execution_requests WHERE id=$1`, runs[0]).Scan(&project); err != nil {
		t.Fatal(err)
	}
	for i, run := range runs {
		id := "obj_out" + string(rune('a'+i))
		insertPacked(t, store, id, "executor", "w-scratch", "/var/kairo", strings.Repeat("ab", 32))
		if _, err := store.testExec(`UPDATE data_objects SET kind='output',source_id=$2,lifecycle='durable',project_scope_id=$3,manifest='path	bytes	sha256	mtime_ns',packed_at=$4 WHERE id=$1`,
			id, run, project, time.Now().UTC().Add(time.Duration(i-10)*time.Minute).Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
	}
	reader := schedulerExecutionSpec("reader")
	reader.Scope.Project = "infer"
	reader.Inputs = []datainput.Input{{Name: "old", Object: "obj_outb"}}
	if _, _, err := store.SubmitExecution(ctx, reader); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PacksToMake(ctx, "executor"); err != nil {
		t.Fatal(err)
	}
	dropped := map[string]bool{}
	if err := eachRow(ctx, store.db, `SELECT id,dropped_at IS NOT NULL FROM data_objects WHERE id LIKE 'obj_out%'`, nil, func(rows *sql.Rows) error {
		var id string
		var d bool
		if err := rows.Scan(&id, &d); err != nil {
			return err
		}
		dropped[id] = d
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"obj_outa": true, "obj_outb": false, "obj_outc": true, "obj_outd": false}
	for id, d := range want {
		if dropped[id] != d {
			t.Fatalf("dropped %v, want %v (b is read by an execution, d is the latest)", dropped, want)
		}
	}
}
