package store

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTasksPausedForADayAreCancelled(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	task := func(name, queue string) string {
		return `[[tasks]]
name = "` + name + `"
queue = "` + queue + `"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "` + name + `.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2" }
`
	}
	manifest := "schema_version = 1\n[project]\nname = \"paused\"\n" + task("old", "held") + task("late", "held") + task("fresh", "fresh") + task("running", "running") + task("open", "open") + task("whole", "whole") + task("resumed", "resumed")
	if _, err := store.ApplyProject(ctx, projectSpec(t, manifest)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	stamp := func(ago time.Duration) string { return time.Now().Add(-ago).UTC().Format(time.RFC3339Nano) }
	scopes := func(task, queue string) ScopeSet {
		t.Helper()
		s, err := store.GetScopeByPath(ctx, ScopePath{Project: "paused", Queue: queue, Task: task})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	closeGate := func(scopeID string, ago time.Duration) {
		t.Helper()
		if _, err := store.testExec(`UPDATE admission_gates SET state='closed',generation=generation+1,updated_at=$2 WHERE scope_id=$1`, scopeID, stamp(ago)); err != nil {
			t.Fatal(err)
		}
	}
	touched := func(name string, ago time.Duration) {
		t.Helper()
		if _, err := store.testExec(`UPDATE orchestration_tasks SET updated_at=$2 WHERE name=$1`, name, stamp(ago)); err != nil {
			t.Fatal(err)
		}
	}
	held := scopes("old", "held")
	closeGate(held.Queue.ID, 30*time.Hour)
	touched("old", 26*time.Hour)
	touched("late", time.Hour)
	closeGate(scopes("fresh", "fresh").Task.ID, 2*time.Hour)
	touched("fresh", 26*time.Hour)
	closeGate(scopes("running", "running").Task.ID, 30*time.Hour)
	touched("running", 26*time.Hour)
	if _, err := store.testExec(`UPDATE execution_requests e SET started_at=$1 FROM orchestration_tasks t WHERE t.task_scope_id=e.task_scope_id AND t.name='running'`, stamp(27*time.Hour)); err != nil {
		t.Fatal(err)
	}
	touched("open", 26*time.Hour)
	touched("whole", 26*time.Hour)
	resumed := scopes("resumed", "resumed").Task.ID
	closeGate(resumed, 30*time.Hour)
	touched("resumed", 26*time.Hour)
	before := instantString(time.Now().Add(-PausedCancelAfter))
	if _, err := store.testExec(`UPDATE admission_gates SET state='open',generation=generation+1,updated_at=$2 WHERE scope_id=$1`, resumed, stamp(0)); err != nil {
		t.Fatal(err)
	}
	if done, err := store.cancelPausedTask(ctx, "paused", "resumed", before); err != nil || done {
		t.Fatalf("a task resumed after it was found paused for a day was cancelled: %v %v", done, err)
	}

	cancelled, err := store.CancelPausedTasks(ctx, time.Now())
	if err != nil || !slices.Equal(cancelled, []string{"paused/old"}) {
		t.Fatalf("cancelled %v %v", cancelled, err)
	}
	closeGate(held.Project.ID, 25*time.Hour)
	cancelled, err = store.CancelPausedTasks(ctx, time.Now())
	if err != nil || !slices.Equal(cancelled, []string{"paused/fresh", "paused/open", "paused/resumed", "paused/whole"}) {
		t.Fatalf("cancelled once the project is paused for a day %v %v", cancelled, err)
	}

	states := map[string]string{}
	var result string
	err = eachRow(ctx, store.db, `SELECT name,state,COALESCE(result_json,'') FROM orchestration_tasks`, nil, func(rows *sql.Rows) error {
		var name, state, body string
		if err := rows.Scan(&name, &state, &body); err != nil {
			return err
		}
		states[name] = state
		if name == "old" {
			result = body
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"old": "cancelled", "open": "cancelled", "whole": "cancelled", "fresh": "cancelled", "late": "running", "running": "running", "resumed": "cancelled"} {
		if states[name] != want {
			t.Fatalf("%s is %s, not %s: %v", name, states[name], want, states)
		}
	}
	if !strings.Contains(result, pausedCancelActor) {
		t.Fatalf("result of old %s", result)
	}
	var waiting int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM execution_requests e JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id WHERE t.name='old' AND e.state<>'terminal'`).Scan(&waiting); err != nil || waiting != 0 {
		t.Fatalf("old still has %d executions %v", waiting, err)
	}
	if cancelled, err = store.CancelPausedTasks(ctx, time.Now()); err != nil || len(cancelled) != 0 {
		t.Fatalf("cancelled again %v %v", cancelled, err)
	}
}
