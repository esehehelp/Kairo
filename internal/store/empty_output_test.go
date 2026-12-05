package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestAnEmptyOutputIsDurableWithNoCopyAndIsBroughtAsAnEmptyDirectory(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "durable-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "durable-exec", Root: "D:/kairo", Filesystem: "D:"},
	)
	insertPacked(t, store, "obj_empty", "durable-exec", "d-scratch", "D:/kairo", strings.Repeat("aa", 32))
	insertPacked(t, store, "obj_full", "durable-exec", "d-scratch", "D:/kairo", strings.Repeat("bb", 32))
	if _, err := store.testExec(`UPDATE data_objects SET files=0,lifecycle='durable' WHERE id='obj_empty'`); err != nil {
		t.Fatal(err)
	}
	orders, err := store.CopiesToMake(ctx, "durable-exec")
	if err != nil {
		t.Fatal(err)
	}
	var copied []string
	for _, o := range orders {
		if o.CoveredBy == nil && !o.Drop {
			copied = append(copied, o.ObjectID)
		}
	}
	if len(copied) != 1 || copied[0] != "obj_full" {
		t.Fatalf("copies ordered of %v, want obj_full only", copied)
	}
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES('obj_empty','d-scratch','durable-exec','D:/kairo','D:/kairo/inputs/obj_empty','fetching',$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	execution, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec("lander"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO output_landings(execution_id,run_id,reason,from_run_id,object_id,node_id,store_id,executor_id,state,created_at,updated_at)
		VALUES($1,'exe_new','move','exe_old','obj_empty','node','d-scratch','durable-exec','bringing',$2,$2)`, execution.ID, now()); err != nil {
		t.Fatal(err)
	}
	fetches, err := store.FetchesToMake(ctx, "durable-exec")
	if err != nil {
		t.Fatal(err)
	}
	var input, landing *data.FetchOrder
	for i, o := range fetches {
		switch {
		case o.ObjectID == "obj_empty" && o.RunID == "":
			input = &fetches[i]
		case o.ObjectID == "obj_empty" && o.RunID == "exe_new":
			landing = &fetches[i]
		}
	}
	if input == nil || !input.Empty || input.Source.StoreID != "" {
		t.Fatalf("the empty input's order %+v among %+v", input, fetches)
	}
	if landing == nil || !landing.Empty || landing.Source.StoreID != "" {
		t.Fatalf("the empty landing's order %+v among %+v", landing, fetches)
	}
	if err := store.RecordFetch(ctx, data.FetchMade{ObjectID: "obj_empty", StoreID: "d-scratch", ExecutorID: "durable-exec", Path: "D:/kairo/inputs/obj_empty"}); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := store.db.QueryRow(`SELECT state FROM object_placements WHERE object_id='obj_empty'`).Scan(&state); err != nil || state != "ready" {
		t.Fatalf("placement %s %v", state, err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET project_scope_id=$1,name='empty-result' WHERE id='obj_empty'`, execution.ProjectScopeID); err != nil {
		t.Fatal(err)
	}
	declared, err := data.DeclaredStores(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	src, err := data.InputSourceTx(ctx, store.db, declared, execution.ProjectScopeID, datainput.Input{Name: "x", Data: "empty-result"})
	if err != nil || len(src.Places) == 0 || src.Places[0].StoreID != "d-scratch" {
		t.Fatalf("the empty data not read where it was brought: %+v %v", src, err)
	}
}

func TestAnEmptyOutputsSourceIsDeletedWithNoCopy(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	declareTestStore(t, store, machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"})
	for id, files := range map[string]int{"obj_empty": 0, "obj_full": 2} {
		insertPacked(t, store, id, "executor", "d-scratch", "D:/kairo", strings.Repeat("aa", 32))
		run := "exe_" + strings.TrimPrefix(id, "obj_")
		if _, err := store.testExec(`UPDATE data_objects SET kind='output',files=$2,lifecycle='durable',source_id=$3,source_path=$4,source_state='present' WHERE id=$1`,
			id, files, run, "D:/kairo/outputs/"+run); err != nil {
			t.Fatal(err)
		}
	}
	orders, err := store.DeletionsToMake(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	if len(orders) != 1 || orders[0].ObjectID != "obj_empty" {
		t.Fatalf("deletions %+v, want the empty output's source only (the other has no copy yet)", orders)
	}
}
