package store

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestAnExecutorNoLongerDeclaredIsDisabled(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	scratch := machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"}
	declareTestStore(t, store, scratch)
	ctx := context.Background()
	other := Executor{ID: "other", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{}`), Enabled: true}
	if err := store.UpsertExecutor(ctx, other); err != nil {
		t.Fatal(err)
	}
	launch := authorizeScratchTest(t, store, "undeclared")

	gone, err := store.UndeclareExecutors(ctx, "node", []string{"other"})
	if err != nil || !slices.Equal(gone, []string{"executor"}) {
		t.Fatalf("undeclared %v %v", gone, err)
	}
	if gone, err = store.UndeclareExecutors(ctx, "node", []string{"other"}); err != nil || len(gone) != 0 {
		t.Fatalf("undeclared again %v %v", gone, err)
	}
	info, err := data.ExecutorInfoTx(ctx, store.db, "executor")
	if err != nil || info.Enabled || info.Serves(scratch, "executor") {
		t.Fatalf("executor %+v %v", info, err)
	}
	if info, err = data.ExecutorInfoTx(ctx, store.db, "other"); err != nil || !info.Enabled || !info.Serves(scratch, "other") {
		t.Fatalf("other %+v %v", info, err)
	}
	var lease string
	if err := store.db.QueryRowContext(ctx, `SELECT state FROM leases WHERE id=$1`, launch.Lease.ID).Scan(&lease); err != nil || lease != "stale" {
		t.Fatalf("lease %q %v", lease, err)
	}
	var events int
	if err := store.db.QueryRowContext(ctx, `SELECT count(*) FROM coordination_events WHERE event_type='executor_undeclared' AND aggregate_id='executor'`).Scan(&events); err != nil || events != 1 {
		t.Fatalf("events %d %v", events, err)
	}

	if err := store.UpsertExecutor(ctx, Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if info, err = data.ExecutorInfoTx(ctx, store.db, "executor"); err != nil || !info.Enabled {
		t.Fatalf("declared again %+v %v", info, err)
	}
}

func TestAnEvictionUnderWayIsHandedOverWithItsStore(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	declareTestStore(t, store, machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"})
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "other", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"pack_addr":"192.0.2.11:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	insertPacked(t, store, "obj_evicting", "executor", "d-scratch", "D:/kairo", strings.Repeat("ab", 32))
	if _, err := store.testExec(`UPDATE data_objects SET lifecycle='temporal',source_path='D:/kairo/outputs/obj_evicting',source_state='evicting' WHERE id='obj_evicting'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UndeclareExecutors(ctx, "node", []string{"other"}); err != nil {
		t.Fatal(err)
	}
	var executor string
	if err := store.db.QueryRowContext(ctx, `SELECT executor_id FROM data_objects WHERE id='obj_evicting'`).Scan(&executor); err != nil || executor != "other" {
		t.Fatalf("an eviction under way left with executor %q %v", executor, err)
	}
	orders, err := store.EvictionsToMake(ctx, "other", nil)
	if err != nil || len(orders) != 1 || orders[0].ObjectID != "obj_evicting" {
		t.Fatalf("evictions for the store's executor now %+v %v", orders, err)
	}
	if err := store.SettleEviction(ctx, data.EvictionSettled{ExecutorID: "other", Kind: orders[0].Kind, ObjectID: "obj_evicting", StoreID: "d-scratch", Evicted: true}); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := store.db.QueryRowContext(ctx, `SELECT source_state FROM data_objects WHERE id='obj_evicting'`).Scan(&state); err != nil || state != data.SourceEvicted {
		t.Fatalf("settled eviction %q %v", state, err)
	}
}
