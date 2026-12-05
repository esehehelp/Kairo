package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"kairo/internal/machine"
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
	if _, err := store.ApplyMachines(ctx, storesSpec(other), false); err != nil {
		t.Fatalf("a store taken away once its work ended (kept scratch left to ScratchLeave): %v", err)
	}
}
