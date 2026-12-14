package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
)

func TestAFetchOfTemporalDataNothingCanBringIsDroppedOnceNoWorkWaitsForIt(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/")
	addTestDisk(t, store, "node", "/big")
	ctx := context.Background()
	declareTestStore(t, store,
		machine.Store{ID: "w-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "/var/kairo", Filesystem: "/"},
		machine.Store{ID: "b-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "/big/kairo", Filesystem: "/big"},
	)
	old := time.Now().Add(-2 * time.Hour).UTC().Format(time.RFC3339Nano)
	fresh := time.Now().UTC().Format(time.RFC3339Nano)
	for _, o := range []struct{ id, transfer, placed string }{{"obj_gone", "", old}, {"obj_fresh", "", fresh}, {"obj_packing", "packing", old}} {
		insertPacked(t, store, o.id, "executor", "w-scratch", "/var/kairo", strings.Repeat("ab", 32))
		if _, err := store.testExec(`UPDATE data_objects SET lifecycle='temporal',source_state='evicted',transfer_state=NULLIF($2,'') WHERE id=$1`, o.id, o.transfer); err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES($1,'b-scratch','executor','/big/kairo','/big/kairo/inputs/'||$1,'fetching',$2,$2)`, o.id, o.placed); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.OrderRegenerations(ctx); err != nil {
		t.Fatal(err)
	}
	placed := func(id string) bool {
		t.Helper()
		var n int
		if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM object_placements WHERE object_id=$1`, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n > 0
	}
	if placed("obj_gone") {
		t.Fatal("a fetch of temporal data with its source evicted, no copy and no transfer pack, that no work waits for, is still fetching after two hours")
	}
	if !placed("obj_fresh") || !placed("obj_packing") {
		t.Fatalf("dropped a fetch ordered just now (%v) or one whose transfer pack is being made (%v)", !placed("obj_fresh"), !placed("obj_packing"))
	}
	var reason string
	if err := store.db.QueryRowContext(ctx, `SELECT payload_json::jsonb->>'reason' FROM coordination_events WHERE event_type='fetch_dropped' AND aggregate_id='obj_gone'`).Scan(&reason); err != nil || !strings.Contains(reason, "nothing can bring") {
		t.Fatalf("fetch_dropped %q %v", reason, err)
	}
}
