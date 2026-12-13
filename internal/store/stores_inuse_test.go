package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestAVolatileStoreRunningWorkUsesIsNotTakenAway(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	scratch := machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"}
	other := machine.Store{ID: "d-other", Class: machine.StoreVolatile, Node: "node", Root: "D:/other", Filesystem: "D:"}
	declareTestStore(t, store, scratch, other)
	launch := authorizeScratchTest(t, store, "busy")
	if err := store.RecordAttemptScratch(ctx, scratchOf(launch, "d-scratch")); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRunOutput(ctx, outputOf(launch, "d-scratch")); err != nil {
		t.Fatal(err)
	}
	if err := store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	for _, dryRun := range []bool{true, false} {
		_, err := store.ApplyMachines(ctx, storesSpec(other), dryRun)
		if !errors.Is(err, ErrMachineConflict) || !strings.Contains(err.Error(), "attempt "+launch.Attempt.ID) || !strings.Contains(err.Error(), "run "+launch.RunID) {
			t.Fatalf("dry run %v: a store a running attempt uses taken away: %v", dryRun, err)
		}
	}
	moved := scratch
	moved.Root = "D:/kairo2"
	if _, err := store.ApplyMachines(ctx, storesSpec(moved, other), true); !errors.Is(err, ErrMachineConflict) {
		t.Fatalf("a store a running attempt uses moved: %v", err)
	}
	finishLaunch(t, store, launch, 1)
	if _, err := store.ApplyMachines(ctx, storesSpec(other), true); !errors.Is(err, ErrMachineConflict) || !strings.Contains(err.Error(), "d-scratch holds the kept scratch of attempt "+launch.Attempt.ID+" (not yet settled)") {
		t.Fatalf("a store whose scratch is not yet settled let go: %v", err)
	}
	if err := store.SettleScratch(ctx, data.ScratchSettled{AttemptID: launch.Attempt.ID, State: "kept"}); err != nil {
		t.Fatal(err)
	}
	for _, dryRun := range []bool{true, false} {
		_, err := store.ApplyMachines(ctx, storesSpec(other), dryRun)
		if !errors.Is(err, ErrMachineConflict) || !strings.Contains(err.Error(), "d-scratch holds the kept scratch of attempt "+launch.Attempt.ID+" (apply with --force") {
			t.Fatalf("dry run %v: a store holding kept scratch let go: %v", dryRun, err)
		}
	}
	if _, err := store.ApplyMachines(ctx, storesSpec(moved, other), true); !errors.Is(err, ErrMachineConflict) {
		t.Fatalf("a store holding kept scratch moved: %v", err)
	}
	if _, err := store.ApplyMachinesForced(ctx, storesSpec(other), false, true); err != nil {
		t.Fatalf("a store holding kept scratch not let go when forced: %v", err)
	}
}

func TestANodesLastVolatileStoreIsLetGoOnlyWhenForced(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	scratch := machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"}
	durable := machine.Store{ID: "d-durable", Class: machine.StoreDurable, Node: "node", Root: "D:/durable", Filesystem: "D:"}
	declareTestStore(t, store, scratch, durable)
	for _, dryRun := range []bool{true, false} {
		_, err := store.ApplyMachines(ctx, storesSpec(durable), dryRun)
		if !errors.Is(err, ErrMachineConflict) || !strings.Contains(err.Error(), "d-scratch is node node's last volatile store") {
			t.Fatalf("dry run %v: a node's last volatile store let go: %v", dryRun, err)
		}
	}
	moved := scratch
	moved.Root = "D:/kairo2"
	if _, err := store.ApplyMachines(ctx, storesSpec(moved, durable), true); err != nil {
		t.Fatalf("a node's last volatile store moved on the node: %v", err)
	}
	if _, err := store.ApplyMachinesForced(ctx, storesSpec(durable), true, true); err != nil {
		t.Fatalf("a node's last volatile store not let go when forced: %v", err)
	}
	if _, err := store.testExec(`UPDATE nodes SET enabled=FALSE WHERE id='node'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyMachines(ctx, storesSpec(durable), false); err != nil {
		t.Fatalf("a retired node's last volatile store not let go: %v", err)
	}
}
