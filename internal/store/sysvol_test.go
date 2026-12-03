package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"kairo/internal/machine"
)

func TestNoNewStoreGoesOnANodesSystemDrive(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "C:")
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	onC := machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "C:/kairo", Filesystem: "C:"}
	onD := machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "D:/kairo", Filesystem: "D:"}
	declareTestStore(t, store, onC)
	if err := store.UpsertNode(ctx, Node{ID: "node", Name: "node", OS: "windows", Architecture: "amd64", Attributes: json.RawMessage(`{"system_volume":"C:"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	kept := onC
	kept.ReserveFreeBytes = 600 << 30
	if _, err := store.ApplyMachines(ctx, storesSpec(kept, onD), false); err != nil {
		t.Fatalf("a store already on the system drive changed: %v", err)
	}
	moved := onC
	moved.Root = "c:/elsewhere"
	if _, err := store.ApplyMachines(ctx, storesSpec(moved, onD), false); err == nil || !strings.Contains(err.Error(), "system drive") {
		t.Fatalf("a store moved within the system drive: %v", err)
	}
	if _, err := store.ApplyMachines(ctx, storesSpec(onD), false); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyMachines(ctx, storesSpec(onC, onD), false); err == nil || !strings.Contains(err.Error(), "C:/kairo is on C:") {
		t.Fatalf("a store declared again on the system drive: %v", err)
	}
}
