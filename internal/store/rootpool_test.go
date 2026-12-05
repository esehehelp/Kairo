package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestAContainersRootDiskTakesItsReserveOfTheThinPool(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "ctr", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"environment":"wsl2","runtime":"incus","root_pool":"lvm-thin:pve/data","root_reserve_bytes":"2147483648"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, store, "node", "ctr")
	observe := func(id, kind, identity string, total, free int64) {
		t.Helper()
		if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: id, NodeID: "node", ProviderID: "gpu-provider", Kind: kind, StableIdentity: identity, Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
			t.Fatal(err)
		}
		at := time.Now().UTC()
		if err := store.RecordObservation(ctx, Observation{ResourceID: id, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
	observe("ram", "ram", "physical-memory", 64<<30, 40<<30)
	observe("pool", "disk", "lvm-thin:pve/data", 50<<30, 3<<30)
	submit := func(name string) string {
		t.Helper()
		spec := schedulerExecutionSpec(name)
		spec.Image = testImagePin
		spec.Exclusive, spec.Checkpointable, spec.Preemptible = []ExclusiveRequest{}, false, false
		spec.ExecutorSelector = json.RawMessage(`{"labels":{"environment":"wsl2"}}`)
		e, _, err := store.SubmitExecution(ctx, spec)
		if err != nil {
			t.Fatal(err)
		}
		return e.ID
	}
	first := submit("first")
	reservation, err := store.ReserveNext(ctx, "ctr")
	if err != nil || reservation == nil || reservation.Execution.ID != first {
		t.Fatalf("first not reserved on ctr: %+v %v", reservation, err)
	}
	var reserved int64
	if err := store.db.QueryRow(`SELECT COALESCE(SUM(quantity),0) FROM lease_items WHERE lease_id=$1 AND kind='disk' AND filesystem='lvm-thin:pve/data'`, reservation.Lease.ID).Scan(&reserved); err != nil || reserved != 2<<30 {
		t.Fatalf("the root's reserve of the pool: %d %v", reserved, err)
	}
	second := submit("second")
	if r, err := store.ReserveNext(ctx, "ctr"); err != nil || r != nil {
		t.Fatalf("second placed with the pool at its floor: %+v %v", r, err)
	}
	if reason, detail := waitOf(t, store, second); reason != "insufficient_disk" || !strings.Contains(detail, "lvm-thin:pve/data") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	observe("pool", "disk", "lvm-thin:pve/data", 50<<30, 20<<30)
	if r, err := store.ReserveNext(ctx, "ctr"); err != nil || r == nil || r.Execution.ID != second {
		t.Fatalf("second with room in the pool: %+v %v", r, err)
	}
}

func TestAWslcContainerTakesItsReserveOfTheStoreThatHoldsTheNodesContainers(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "win", NodeID: "node", Kind: "wslc", Attributes: json.RawMessage(`{"environment":"wsl2","runtime":"wslc"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	observe := func(id, kind, identity string, total, free int64) {
		t.Helper()
		if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: id, NodeID: "node", ProviderID: "gpu-provider", Kind: kind, StableIdentity: identity, Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
			t.Fatal(err)
		}
		at := time.Now().UTC()
		if err := store.RecordObservation(ctx, Observation{ResourceID: id, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
	observe("ram", "ram", "physical-memory", 64<<30, 40<<30)
	observe("f", "disk", "F:", 50<<30, 6<<30)
	submit := func(name string) string {
		t.Helper()
		spec := schedulerExecutionSpec(name)
		spec.Image = testImagePin
		spec.Exclusive, spec.Checkpointable, spec.Preemptible = []ExclusiveRequest{}, false, false
		spec.ExecutorSelector = json.RawMessage(`{"labels":{"environment":"wsl2"}}`)
		e, _, err := store.SubmitExecution(ctx, spec)
		if err != nil {
			t.Fatal(err)
		}
		return e.ID
	}
	first := submit("first")
	if r, err := store.ReserveNext(ctx, "win"); err != nil || r != nil {
		t.Fatalf("a container placed with no volatile store for its scratch and output: %+v %v", r, err)
	}
	if reason, detail := waitOf(t, store, first); reason != "insufficient_disk" || !strings.Contains(detail, "no usable volatile store") {
		t.Fatalf("first waits for %s %s", reason, detail)
	}
	declareTestStore(t, store, machine.Store{ID: "f-volatile", Class: machine.StoreVolatile, Node: "node", Root: "F:/_kairo-volatile", Filesystem: "F:", Containers: true})
	storeTotal, storeFree := int64(50<<30), int64(6<<30)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "f-volatile", ExecutorID: "win", Root: "F:/_kairo-volatile", Usable: true, TotalBytes: &storeTotal, FreeBytes: &storeFree}); err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "win")
	if err != nil || reservation == nil || reservation.Execution.ID != first {
		t.Fatalf("first not reserved: %+v %v", reservation, err)
	}
	var reserved int64
	if err := store.db.QueryRow(`SELECT COALESCE(SUM(quantity),0) FROM lease_items WHERE lease_id=$1 AND kind='disk' AND filesystem='F:'`, reservation.Lease.ID).Scan(&reserved); err != nil || reserved != 2<<30 {
		t.Fatalf("the container's reserve of the store's disk: %d %v", reserved, err)
	}
	third := submit("second")
	if r, err := store.ReserveNext(ctx, "win"); err != nil || r != nil {
		t.Fatalf("third placed with F: at its floor: %+v %v", r, err)
	}
	if reason, detail := waitOf(t, store, third); reason != "insufficient_disk" || !strings.Contains(detail, "disk F:") {
		t.Fatalf("wait %s %s", reason, detail)
	}
}
