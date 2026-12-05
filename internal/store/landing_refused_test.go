package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestALandingRefusedForRoomSaysSo(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	declareTestStore(t, store, machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"})
	ctx := context.Background()
	execution, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec("landing"))
	if err != nil {
		t.Fatal(err)
	}
	insertPacked(t, store, "obj_out", "executor", "d-scratch", "D:/kairo", strings.Repeat("ab", 32))
	if _, err := store.testExec(`INSERT INTO output_landings(execution_id,run_id,reason,from_run_id,object_id,node_id,store_id,executor_id,state,created_at,updated_at)
		VALUES($1,'exe_new','move','exe_old','obj_out','node','d-scratch','executor','bringing',$2,$2)`, execution.ID, now()); err != nil {
		t.Fatal(err)
	}
	if err := store.RefuseFetch(ctx, data.FetchRefused{ObjectID: "obj_out", StoreID: "d-scratch", ExecutorID: "executor", FreeBytes: 10, NeedBytes: 900, LeaveBytes: 100}); err != nil {
		t.Fatal(err)
	}
	var problem, state string
	if err := store.db.QueryRow(`SELECT COALESCE(problem,''),state FROM output_landings WHERE execution_id=$1`, execution.ID).Scan(&problem, &state); err != nil ||
		state != "bringing" || !strings.Contains(problem, "no room on d-scratch: 10 bytes free, 900 to bring") {
		t.Fatalf("landing %s %q %v", state, problem, err)
	}
}

func TestALandingThatCanNeverBeBroughtFails(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	declareTestStore(t, store, machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"})
	ctx := context.Background()
	landing := func(name, fromRun string, created time.Time) string {
		t.Helper()
		execution, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec(name))
		if err != nil {
			t.Fatal(err)
		}
		at := created.UTC().Format(time.RFC3339Nano)
		if _, err := store.testExec(`INSERT INTO output_landings(execution_id,run_id,reason,from_run_id,node_id,state,created_at,updated_at)
			VALUES($1,$1,'move',$2,'node','waiting',$3,$3)`, execution.ID, fromRun, at); err != nil {
			t.Fatal(err)
		}
		return execution.ID
	}
	insertPacked(t, store, "obj_temporal", "executor", "d-scratch", "D:/kairo", strings.Repeat("ab", 32))
	if _, err := store.testExec(`UPDATE data_objects SET kind='output',source_id='exe_temporal',lifecycle='temporal' WHERE id='obj_temporal'`); err != nil {
		t.Fatal(err)
	}
	insertPacked(t, store, "obj_packing", "executor", "d-scratch", "D:/kairo", strings.Repeat("cd", 32))
	if _, err := store.testExec(`UPDATE data_objects SET kind='output',source_id='exe_packing',lifecycle='durable',state='packing' WHERE id='obj_packing'`); err != nil {
		t.Fatal(err)
	}
	temporal := landing("temporal", "exe_temporal", time.Now())
	stale := landing("stale", "exe_nothing", time.Now().Add(-7*time.Hour))
	fresh := landing("fresh", "exe_nothing_yet", time.Now())
	packing := landing("packing", "exe_packing", time.Now().Add(-7*time.Hour))
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	landingIs := func(id, wantState, wantProblem string) {
		t.Helper()
		var state, problem string
		if err := store.db.QueryRow(`SELECT state,COALESCE(problem,'') FROM output_landings WHERE execution_id=$1`, id).Scan(&state, &problem); err != nil {
			t.Fatal(err)
		}
		if state != wantState || wantProblem == "" && problem != "" || !strings.Contains(problem, wantProblem) {
			t.Fatalf("landing %s %q, want %s %q", state, problem, wantState, wantProblem)
		}
	}
	landingIs(temporal, "failed", "is not kept durable")
	landingIs(stale, "waiting", "is not packed 6h00m after it was ordered")
	landingIs(fresh, "waiting", "")
	landingIs(packing, "waiting", "")
	insertPacked(t, store, "obj_late", "executor", "d-scratch", "D:/kairo", strings.Repeat("ef", 32))
	if _, err := store.testExec(`UPDATE data_objects SET kind='output',source_id='exe_nothing',lifecycle='durable',packed_at=$1 WHERE id='obj_late'`, now()); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	landingIs(stale, "bringing", "")
}
