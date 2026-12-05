package store

import (
	"context"
	"encoding/json"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestAnIncusContainerReservesItsRootOnTheContainersStoresFilesystem(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "lx", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"environment":"wsl2","runtime":"incus"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	observeNodeResource(t, store, "node", "ram", "ram", "physical-memory", 64<<30, 40<<30)
	observeNodeResource(t, store, "node", "v", "disk", "/srv/kairo-volatile", 100<<30, 30<<30)
	declareTestStore(t, store, machine.Store{ID: "v", Class: machine.StoreVolatile, Node: "node", Root: "/srv/kairo-volatile/store", Filesystem: "/srv/kairo-volatile", Containers: true})
	total, free := int64(100<<30), int64(30<<30)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "v", ExecutorID: "lx", Root: "/srv/kairo-volatile/store", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	job, _, err := store.SubmitExecution(ctx, scratchContainerSpec("job", 4<<30))
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "lx")
	if err != nil || reservation == nil || reservation.Execution.ID != job.ID {
		reason, detail := waitOf(t, store, job.ID)
		t.Fatalf("not reserved: %+v %v (%s: %s)", reservation, err, reason, detail)
	}
	var reserved int64
	if err := store.db.QueryRow(`SELECT COALESCE(SUM(quantity),0) FROM lease_items WHERE lease_id=$1 AND kind='disk' AND filesystem='/srv/kairo-volatile'`, reservation.Lease.ID).Scan(&reserved); err != nil || reserved != 4<<30+2<<30 {
		t.Fatalf("disk reserved on the containers store's filesystem: %d %v", reserved, err)
	}
}
