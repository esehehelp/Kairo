package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"kairo/internal/orchestration"
)

func projectSpec(t *testing.T, source string) orchestration.Validated {
	t.Helper()
	parsed, err := orchestration.Parse([]byte(source))
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func orchestrationManifestOf(project string) string {
	m := strings.ReplaceAll(orchestrationManifest(), `name = "orchestrated"`, `name = "`+project+`"`)
	return strings.ReplaceAll(strings.ReplaceAll(m, `"prepare"`, `"prepare-`+project+`"`), `"train"`, `"train-`+project+`"`)
}

func orchestrationManifest() string {
	return `schema_version = 1
[project]
name = "orchestrated"

[[tasks]]
name = "prepare"
queue = "data"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "prepare.py"]
cwd = "/work"
checkpointable = false
preemptible = false
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1

[[tasks]]
name = "train"
queue = "training"
depends_on = ["prepare"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "train.py"]
cwd = "/work"
checkpointable = true
preemptible = true
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
`
}

func completeNextOrchestrationExecution(t *testing.T, store *Store, exitCode int) ExecutionRequest {
	t.Helper()
	ctx := context.Background()
	reservation, err := store.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, exitCode, ""); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	return launch.Execution
}

func TestProjectTaskDAGReconcilesIntoImmutableExecutions(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	spec := projectSpec(t, orchestrationManifest())
	applied, err := store.ApplyProject(ctx, spec)
	if err != nil || applied.Idempotent || len(applied.Created) != 2 {
		t.Fatalf("apply: %+v err=%v", applied, err)
	}
	if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := store.GetProjectStatus(ctx, "orchestrated")
	if err != nil {
		t.Fatal(err)
	}
	if status.Tasks[0].Name != "prepare" || status.Tasks[0].State != "running" || len(status.Tasks[0].Executions) != 1 {
		t.Fatalf("prepare was not started: %+v", status)
	}
	if status.Tasks[1].Name != "train" || status.Tasks[1].State != "pending" || len(status.Tasks[1].Executions) != 0 {
		t.Fatalf("dependency was bypassed: %+v", status)
	}
	first := completeNextOrchestrationExecution(t, store, 0)
	if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	status, err = store.GetProjectStatus(ctx, "orchestrated")
	if err != nil {
		t.Fatal(err)
	}
	if status.Tasks[0].State != "succeeded" || status.Tasks[1].State != "running" || len(status.Tasks[1].Executions) != 1 {
		t.Fatalf("DAG did not advance: %+v", status)
	}
	if first.TaskScopeID == nil || status.Tasks[0].Executions[0].ExecutionID != first.ID {
		t.Fatal("logical task was not durably bound to its execution")
	}
}

func TestFailedTaskBlocksDependents(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, orchestrationManifest())); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	completeNextOrchestrationExecution(t, store, 9)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := store.GetProjectStatus(ctx, "orchestrated")
	if err != nil {
		t.Fatal(err)
	}
	if status.Tasks[0].State != "failed" || status.Tasks[1].State != "blocked" || len(status.Tasks[1].Executions) != 0 {
		t.Fatalf("failure did not block dependent: %+v", status)
	}
}

func TestRunToCompletionResumesCheckpointedExecution(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	parsed := projectSpec(t, `schema_version = 1
[project]
name = "orchestrated"
[[tasks]]
name = "active-train"
queue = "training"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "train.py"]
cwd = "/work"
checkpointable = true
preemptible = true
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
`)
	if _, err := store.ApplyProject(ctx, parsed); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	epoch := launch.Lease.CoordinationEpoch
	if err = store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	commandID, err := store.EnqueueSuspend(ctx, launch.Attempt.ID, "scope_pause", "test")
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, "checkpointed", json.RawMessage(`{"continuation_ref":"checkpoint://step-5"}`)); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 75, ""); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := store.GetProjectStatus(ctx, "orchestrated")
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Tasks) != 1 || len(status.Tasks[0].Executions) != 2 || status.Tasks[0].Executions[1].Reason != "continuation" {
		t.Fatalf("continuation was not submitted: %+v", status)
	}
	second, err := store.GetExecution(ctx, status.Tasks[0].Executions[1].ExecutionID)
	if err != nil || second.InputContinuationRef == nil || *second.InputContinuationRef != "checkpoint://step-5" {
		t.Fatalf("opaque continuation was not carried: %+v %v", second, err)
	}
}

func TestTaskDeclarationIsImmutable(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	source := orchestrationManifest()
	if _, err := store.ApplyProject(ctx, projectSpec(t, source)); err != nil {
		t.Fatal(err)
	}
	changed := strings.Replace(source, "cwd = \"/work\"", "cwd = \"/other\"", 1)
	if _, err := store.ApplyProject(ctx, projectSpec(t, changed)); !errors.Is(err, ErrOrchestrationConflict) {
		t.Fatalf("changed task declaration error=%v", err)
	}
}

func TestATaskNameIsDeclaredInOneProjectOnly(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	source := orchestrationManifest()
	if _, err := store.ApplyProject(ctx, projectSpec(t, source)); err != nil {
		t.Fatal(err)
	}
	other := strings.ReplaceAll(source, `name = "orchestrated"`, `name = "other"`)
	_, err := store.ApplyProject(ctx, projectSpec(t, other))
	if !errors.Is(err, ErrTaskNameTaken) || !strings.Contains(err.Error(), "prepare (in orchestrated)") || !strings.Contains(err.Error(), "train (in orchestrated)") {
		t.Fatalf("tasks of names another project declares error=%v", err)
	}
	var declared int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM orchestration_tasks t JOIN coordination_scopes p ON p.id=t.project_scope_id WHERE p.external_key='other'`).Scan(&declared); err != nil || declared != 0 {
		t.Fatalf("other declares %d task(s) err=%v", declared, err)
	}
	renamed := strings.ReplaceAll(strings.ReplaceAll(other, `"prepare"`, `"prepare-r2"`), `"train"`, `"train-r2"`)
	applied, err := store.ApplyProject(ctx, projectSpec(t, renamed))
	if err != nil || len(applied.Created) != 2 {
		t.Fatalf("renamed tasks applied=%+v err=%v", applied, err)
	}
	again, err := store.ApplyProject(ctx, projectSpec(t, source))
	if err != nil || len(again.Created) != 0 || again.Unchanged != 2 {
		t.Fatalf("the project that declares them applied again=%+v err=%v", again, err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET name='prepare' WHERE name='prepare-r2'`); err == nil || !strings.Contains(err.Error(), "orchestration_tasks_name_unique") {
		t.Fatalf("a task renamed to a name another project declares err=%v", err)
	}
}

func TestAnInvalidTaskIsBlockedNotThePass(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	for _, project := range []string{"orchestrated", "planned-before", "refused", "other"} {
		if _, err := store.ApplyProject(ctx, projectSpec(t, orchestrationManifestOf(project))); err != nil {
			t.Fatal(err)
		}
	}
	scope := func(project, task string) string {
		t.Helper()
		var id string
		if err := store.db.QueryRow(`SELECT t.task_scope_id FROM orchestration_tasks t JOIN coordination_scopes p ON p.id=t.project_scope_id WHERE p.external_key=$1 AND t.name=$2`, project, task+"-"+project).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET execution_template_json=jsonb_set(execution_template_json::jsonb,'{capacity,strength}','"granted"')::text WHERE task_scope_id=$1`, scope("orchestrated", "prepare")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO orchestration_decisions(decision_key,task_scope_id,execution_ordinal,reason,trigger_json,execution_spec_json,state,created_at)
		VALUES('bad-plan',$1,0,'initial','{}',$2,'planned','2026-11-28T00:00:00Z')`, scope("planned-before", "prepare"),
		`{"client_request_id":"bad-plan","scope":{"project":"planned-before","queue":"data","task":"prepare-planned-before"},"argv":["python","prepare.py"],"cwd":"/work","executor_selector":{"labels":{"environment":"wsl2"}},"capacity":{"strength":"granted","disks":null}}`); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		`CREATE FUNCTION refuse_plan() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused for the test'; END; $$`,
		`CREATE TRIGGER refuse_plan BEFORE INSERT ON orchestration_decisions FOR EACH ROW WHEN (NEW.task_scope_id='` + scope("refused", "prepare") + `') EXECUTE FUNCTION refuse_plan()`,
	} {
		if _, err := store.testExec(query); err != nil {
			t.Fatal(err)
		}
	}
	err := store.ReconcileProjectTasks(ctx)
	if err == nil || !strings.Contains(err.Error(), "refused/prepare") || !strings.Contains(err.Error(), "refused for the test") || strings.Contains(err.Error(), "orchestrated") || strings.Contains(err.Error(), "planned-before") {
		t.Fatalf("the pass: %v", err)
	}
	status := func(project string) map[string]TaskStatus {
		t.Helper()
		got, err := store.GetProjectStatus(ctx, project)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]TaskStatus{}
		for _, task := range got.Tasks {
			out[strings.TrimSuffix(task.Name, "-"+project)] = task
		}
		return out
	}
	if p := status("orchestrated")["prepare"]; p.State != "blocked" || !strings.Contains(string(p.Result), "only admitted capacity is supported") || len(p.Executions) != 0 {
		t.Fatalf("the task of a capacity not admitted: %+v", p)
	}
	if p := status("planned-before")["prepare"]; p.State != "blocked" || !strings.Contains(string(p.Result), "only admitted capacity is supported") || len(p.Executions) != 0 {
		t.Fatalf("the task planned before: %+v", p)
	}
	var state string
	if err := store.db.QueryRow(`SELECT state FROM orchestration_decisions WHERE decision_key='bad-plan'`).Scan(&state); err != nil || state != "abandoned" {
		t.Fatalf("the plan made before: %s %v", state, err)
	}
	if p := status("refused")["prepare"]; p.State != "pending" || len(p.Executions) != 0 {
		t.Fatalf("the task the database refused: %+v", p)
	}
	if p := status("other")["prepare"]; p.State != "running" || len(p.Executions) != 1 {
		t.Fatalf("the other project's task: %+v", p)
	}
	if _, err := store.testExec(`DROP TRIGGER refuse_plan ON orchestration_decisions`); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if p := status("refused")["prepare"]; p.State != "running" || len(p.Executions) != 1 {
		t.Fatalf("the task the database refused, once it does not: %+v", p)
	}
}
