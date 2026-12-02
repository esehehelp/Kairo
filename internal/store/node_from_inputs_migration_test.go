package store

import (
	"context"
	"database/sql"
	"testing"

	"kairo/internal/pgtest"
)

func TestWaitingExecutionsPlannedWhereTheirInputsAreMayBePlannedAgain(t *testing.T) {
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
	if err = CreateSchemaAt(ctx, tx, 67); err != nil {
		t.Fatal(err)
	}
	stamp := "2026-12-02T00:00:00Z"
	if _, err = tx.ExecContext(ctx, `INSERT INTO coordination_scopes VALUES('p','project',NULL,'proj',$1,$1),('t-free','task','p','free',$1,$1),('t-node','task','p','bench',$1,$1)`, stamp); err != nil {
		t.Fatal(err)
	}
	for _, task := range []struct{ scope, template string }{
		{"t-free", `{"schema_version":2,"argv":["x"],"cwd":"/w","executor":{"labels":{}}}`},
		{"t-node", `{"schema_version":2,"argv":["x"],"cwd":"/w","executor":{"labels":{},"node":"pve0"}}`},
	} {
		if _, err = tx.ExecContext(ctx, `INSERT INTO orchestration_tasks(task_scope_id,project_scope_id,name,queue_name,policy_id,policy_version,spec_digest,spec_json,execution_template_json,state,created_at,updated_at)
			VALUES($1,'p',$1,'q','RunToCompletion',1,'d','{}',$2,'running',$3,$3)`, task.scope, task.template, stamp); err != nil {
			t.Fatal(err)
		}
	}
	const inputs = `[{"name":"corpus","task":"make"}]`
	pinned := `{"labels":{},"node":"pve0"}`
	for i, e := range []struct {
		id, task, reason, state, selector string
		inputs, store                     any
	}{
		{"e-moves", "t-free", "initial", "waiting", pinned, inputs, nil},
		{"e-declared", "t-node", "initial", "waiting", pinned, inputs, nil},
		{"e-rerun", "t-free", "rerun", "waiting", pinned, inputs, nil},
		{"e-started", "t-free", "initial", "started", pinned, inputs, nil},
		{"e-store", "t-free", "initial", "waiting", pinned, inputs, "a-scratch"},
		{"e-no-inputs", "t-free", "initial", "waiting", pinned, nil, nil},
		{"e-free", "t-free", "initial", "waiting", `{"labels":{}}`, inputs, nil},
	} {
		if _, err = tx.ExecContext(ctx, `INSERT INTO execution_requests(id,project_scope_id,task_scope_id,client_request_id,spec_digest,state,argv_json,cwd,submitted_at,executor_selector_json,inputs_json,store_id)
			VALUES($1,'p',$2,$1,'d',$3,'["x"]','/w',$4,$5,$6,$7)`, e.id, e.task, e.state, stamp, e.selector, e.inputs, e.store); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO orchestration_decisions(decision_key,task_scope_id,execution_ordinal,reason,trigger_json,execution_spec_json,state,created_at) VALUES($1,$2,$3,$4,'{}','{}','submitted',$5)`,
			"k-"+e.id, e.task, i, e.reason, stamp); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO orchestration_task_executions(task_scope_id,execution_ordinal,execution_id,decision_key,reason,created_at) VALUES($1,$2,$3,$4,$5,$6)`,
			e.task, i, e.id, "k-"+e.id, e.reason, stamp); err != nil {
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
	for id, want := range map[string]bool{"e-moves": true, "e-declared": false, "e-rerun": false, "e-started": false, "e-store": false, "e-no-inputs": false, "e-free": false} {
		var got bool
		if err := store.db.QueryRow(`SELECT node_from_inputs FROM execution_requests WHERE id=$1`, id).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: node from its inputs %v, want %v (%v)", id, got, want, err)
		}
	}
}
