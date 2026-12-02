package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"kairo/internal/pgtest"
)

const pinnedTemplate = `{"schema_version":2,"argv":["x"],"cwd":"/w","checkpointable":false,"preemptible":false,"store":"pve0",` +
	`"executor":{"labels":{"site":"pve0"},"node":"pve0"},` +
	`"exclusive":[{"kind":"gpu","count":1,"device":"GPU-A","same_node":false,"min_total_memory_bytes":11000000000,"min_observed_free_memory_bytes":0,"on_external_claim":"wait","on_unattributed_activity":"wait","on_stale_observation":"wait"}],` +
	`"capacity":{"cpu_millis":1000,"ram_bytes":1,"strength":"admitted","disks":[{"filesystem":"/srv/kairo-volatile","reserve_bytes":5,"min_free_after_bytes":0}]}}`

func TestDeclaredPlacementIsTakenOutOfWhatHasNotStarted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dsn := pgtest.DSN(t)
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = CreateSchemaAt(ctx, tx, 64); err != nil {
		t.Fatal(err)
	}
	stamp := "2026-12-01T00:00:00Z"
	selector := `{"container":true,"labels":{"site":"pve0"},"node":"pve0"}`
	for _, s := range []struct{ q string }{
		{`INSERT INTO coordination_scopes VALUES('p','project',NULL,'proj',$1,$1),('k','project',NULL,'kairo',$1,$1),('t-wait','task','p','wait',$1,$1),('t-run','task','p','run',$1,$1),('t-k','task','k','snapshot',$1,$1)`},
	} {
		if _, err = tx.ExecContext(ctx, s.q, stamp); err != nil {
			t.Fatalf("%s: %v", s.q, err)
		}
	}
	for _, task := range []struct{ scope, project, name string }{{"t-wait", "p", "wait"}, {"t-run", "p", "run"}, {"t-k", "k", "snapshot"}} {
		if _, err = tx.ExecContext(ctx, `INSERT INTO orchestration_tasks(task_scope_id,project_scope_id,name,queue_name,policy_id,policy_version,spec_digest,spec_json,execution_template_json,state,created_at,updated_at)
			VALUES($1,$2,$3,'q','RunToCompletion',1,'d','{}',$4,'running',$5,$5)`, task.scope, task.project, task.name, pinnedTemplate, stamp); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range []struct{ id, project, task, state, selector string }{
		{"e-wait", "p", "t-wait", "waiting", selector},
		{"e-moved", "p", "t-wait", "waiting", `{"container":true,"labels":{"site":"pve0"},"node":"pve1"}`},
		{"e-run", "p", "t-run", "started", selector},
		{"e-k", "k", "t-k", "waiting", selector},
	} {
		if _, err = tx.ExecContext(ctx, `INSERT INTO execution_requests(id,project_scope_id,task_scope_id,client_request_id,spec_digest,state,argv_json,cwd,submitted_at,executor_selector_json,store_id)
			VALUES($1,$2,$3,$1,'d',$4,'["x"]','/w',$5,$6,'pve0')`, e.id, e.project, e.task, e.state, stamp, e.selector); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO resource_requests(id,execution_id,request_type,kind,quantity,filesystem,constraints_json,strength) VALUES($1,$2,'exclusive','gpu',1,'','{"device":"GPU-A","min_total_memory_bytes":11000000000}','admitted'),($3,$2,'capacity','disk',5,'/srv/kairo-volatile','{}','admitted')`,
			"g-"+e.id, e.id, "d-"+e.id); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	type seen struct{ selector, store, gpu, disk string }
	read := func(id string) seen {
		t.Helper()
		var s seen
		var storeID sql.NullString
		if err := store.db.QueryRow(`SELECT e.executor_selector_json,e.store_id,g.constraints_json,d.filesystem FROM execution_requests e
			JOIN resource_requests g ON g.execution_id=e.id AND g.kind='gpu' JOIN resource_requests d ON d.execution_id=e.id AND d.kind='disk' WHERE e.id=$1`, id).Scan(&s.selector, &storeID, &s.gpu, &s.disk); err != nil {
			t.Fatal(err)
		}
		s.store = storeID.String
		return s
	}
	if got := read("e-wait"); strings.Contains(got.selector, "node") || strings.Contains(got.selector, "site") || got.store != "" || strings.Contains(got.gpu, "device") || got.disk != "" {
		t.Fatalf("the waiting execution keeps its placement: %+v", got)
	}
	if got := read("e-moved"); !strings.Contains(got.selector, `"node": "pve1"`) || strings.Contains(got.selector, "site") {
		t.Fatalf("Kairo's own node of an execution: %+v", got)
	}
	for _, id := range []string{"e-run", "e-k"} {
		if got := read(id); got.selector != selector || got.store != "pve0" || !strings.Contains(got.gpu, "GPU-A") || got.disk != "/srv/kairo-volatile" {
			t.Fatalf("%s changed: %+v", id, got)
		}
	}
	template := func(scope string) map[string]any {
		t.Helper()
		var body string
		if err := store.db.QueryRow(`SELECT execution_template_json FROM orchestration_tasks WHERE task_scope_id=$1`, scope).Scan(&body); err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(body), &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	if m := template("t-wait"); m["store"] != nil || len(m["executor"].(map[string]any)["labels"].(map[string]any)) != 0 || m["executor"].(map[string]any)["node"] != nil ||
		m["exclusive"].([]any)[0].(map[string]any)["device"] != nil || m["capacity"].(map[string]any)["disks"].([]any)[0].(map[string]any)["filesystem"] != nil {
		t.Fatalf("the task's template keeps its placement: %+v", m)
	}
	for _, scope := range []string{"t-run", "t-k"} {
		if m := template(scope); m["store"] != "pve0" {
			t.Fatalf("%s's template changed: %+v", scope, m)
		}
	}
}

func TestATaskDeclaredWithItsPlacementTakesItsDeclarationWithout(t *testing.T) {
	s := openCoordinationStore(t)
	ctx := context.Background()
	pinned := `schema_version = 1
[project]
name = "proj"
[[tasks]]
name = "fit"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "fit.py"]
cwd = "/work"
`
	if _, err := s.ApplyProject(ctx, projectSpec(t, pinned+`store = "pve0"
[tasks.execution.executor]
node = "pve0"
labels = { site = "pve0" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
device = "GPU-A"
min_total_memory_bytes = 11000000000
[[tasks.execution.capacity.disks]]
filesystem = "/"
reserve_bytes = 5
`)); err != nil {
		t.Fatal(err)
	}
	applied, err := s.ApplyProject(ctx, projectSpec(t, pinned+`[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
min_total_memory_bytes = 11000000000
[[tasks.execution.capacity.disks]]
reserve_bytes = 5
`))
	if errors.Is(err, ErrOrchestrationConflict) || err != nil || applied.Unchanged != 1 {
		t.Fatalf("declared without its placement: %+v %v", applied, err)
	}
	if _, err = s.ApplyProject(ctx, projectSpec(t, pinned+`[[tasks.execution.exclusive]]
kind = "gpu"
count = 2
`)); !errors.Is(err, ErrOrchestrationConflict) {
		t.Fatalf("declared with other needs: %v", err)
	}
}

func TestATaskWithoutGPUsOrDisksDeclaredWithItsPlacementTakesItsDeclarationWithout(t *testing.T) {
	s := openCoordinationStore(t)
	ctx := context.Background()
	base := `schema_version = 1
[project]
name = "proj"
[[tasks]]
name = "serve"
queue = "q"
depends_on = []
policy = "Persistent@v1"
[tasks.execution]
schema_version = 2
argv = ["serve"]
cwd = "/work"
`
	capacity := `[tasks.execution.capacity]
cpu_millis = 4000
ram_bytes = 8589934592
`
	if _, err := s.ApplyProject(ctx, projectSpec(t, base+`store = "windows-f"
[tasks.execution.executor]
node = "windows-host-1"
`+capacity)); err != nil {
		t.Fatal(err)
	}
	applied, err := s.ApplyProject(ctx, projectSpec(t, base+capacity))
	if err != nil || applied.Unchanged != 1 {
		t.Fatalf("declared without its placement: %+v %v", applied, err)
	}
}
