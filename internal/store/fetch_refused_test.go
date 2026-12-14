package store

import (
	"context"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestARefusalOfAFetchTheDaemonCountsAsFittingIsRecorded(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	declareTestStore(t, store, machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "D:/kairo", Filesystem: "D:"})
	free, total := int64(500<<30), int64(1<<40)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-scratch", ExecutorID: "executor", Root: "D:/kairo", Usable: true, FreeBytes: &free, TotalBytes: &total}); err != nil {
		t.Fatal(err)
	}
	insertPacked(t, store, "obj_small", "executor", "d-scratch", "D:/kairo", "ab")
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES('obj_small','d-scratch','executor','D:/kairo','D:/kairo/inputs/obj_small','fetching',$1,$1)`,
		time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if err := store.RefuseFetch(ctx, data.FetchRefused{ObjectID: "obj_small", StoreID: "d-scratch", ExecutorID: "executor", FreeBytes: 1, NeedBytes: 100}); err != nil {
		t.Fatal(err)
	}
	var state, refused string
	if err := store.db.QueryRowContext(ctx, `SELECT state,COALESCE(refused_at,'') FROM object_placements WHERE object_id='obj_small' AND store_id='d-scratch'`).Scan(&state, &refused); err != nil || state != "fetching" || refused == "" {
		t.Fatalf("a refused fetch the store can hold: %s, refused at %q %v", state, refused, err)
	}
}
