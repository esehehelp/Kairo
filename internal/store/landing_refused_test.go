package store

import (
	"context"
	"strings"
	"testing"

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
