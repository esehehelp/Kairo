package store

import (
	"context"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

// An import is packed on the volatile store on its directory's filesystem
// while that one has room, else on the node's store with the most room: a
// directory on a drive with no store, or on a full one, no longer waits on
// the first store by id for room it does not get. One waiting so on a store
// with no room is moved to one with room once it has waited a while (event
// import_moved), not before (issue #53).
func TestAnImportIsPackedWhereThereIsRoom(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	addTestDisk(t, store, "node", "C:")
	declareTestStore(t, store,
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "c-full", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "C:/kairo", Filesystem: "C:", ReserveFreeBytes: 12 << 30},
	)
	report := func(id, root string, free int64) {
		t.Helper()
		total := int64(1 << 40)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: id, ExecutorID: "win-exec", Root: root, Usable: true, FreeBytes: &free, TotalBytes: &total}); err != nil {
			t.Fatal(err)
		}
	}
	report("c-full", "C:/kairo", 9<<30)      // under its 12 GiB reserve
	report("d-scratch", "D:/kairo", 500<<30) // room
	storeOf := func(objectID string) string {
		t.Helper()
		var id string
		if err := store.db.QueryRowContext(ctx, `SELECT store_id FROM data_objects WHERE id=$1`, objectID).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	for _, dir := range []string{"F:/ja2en-imports/pre-speedup", "C:/work/pre-speedup"} {
		imported, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{dir}, Name: "x"})
		if err != nil {
			t.Fatal(err)
		}
		if got := storeOf(imported[0].ObjectID); got != "d-scratch" {
			t.Fatalf("%s packed on %s, which has no room", dir, got)
		}
		if err := store.CancelImport(ctx, imported[0].ObjectID, "operator"); err != nil {
			t.Fatal(err)
		}
	}

	// one put on the full store before: moved, once it has waited
	imported, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{"C:/work/stuck"}, Name: "stuck"})
	if err != nil {
		t.Fatal(err)
	}
	stuck := imported[0].ObjectID
	if _, err := store.testExec(`UPDATE data_objects SET store_id='c-full',root='C:/kairo' WHERE id=$1`, stuck); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PacksToMake(ctx, "win-exec"); err != nil {
		t.Fatal(err)
	}
	if got := storeOf(stuck); got != "c-full" {
		t.Fatalf("an import just made moved to %s", got)
	}
	old := time.Now().UTC().Add(-2 * data.ImportMoveAfter).Format(time.RFC3339Nano)
	if _, err := store.testExec(`UPDATE data_objects SET created_at=$1 WHERE id=$2`, old, stuck); err != nil {
		t.Fatal(err)
	}
	orders, err := store.PacksToMake(ctx, "win-exec")
	if err != nil {
		t.Fatal(err)
	}
	if got := storeOf(stuck); got != "d-scratch" {
		t.Fatalf("a stuck import stayed on %s", got)
	}
	found := false
	for _, o := range orders {
		found = found || o.ObjectID == stuck && o.StoreID == "d-scratch" && o.Root == "D:/kairo"
	}
	var events int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM coordination_events WHERE event_type='import_moved' AND aggregate_id=$1`, stuck).Scan(&events); err != nil || events != 1 || !found {
		t.Fatalf("moved: order %v, events %d %v", found, events, err)
	}
}
