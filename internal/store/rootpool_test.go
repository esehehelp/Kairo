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

func TestAStoreAndTheRootDisksOnOneThinPoolAreCountedOnceAgainstIt(t *testing.T) {
	for _, shared := range []bool{true, false} {
		store := openCoordinationStore(t)
		setupSchedulerInventory(t, store)
		ctx := context.Background()
		if err := store.UpsertExecutor(ctx, Executor{ID: "ctr", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"environment":"wsl2","runtime":"incus","root_pool":"lvm-thin:pve/data","root_reserve_bytes":"2147483648"}`), Enabled: true}); err != nil {
			t.Fatal(err)
		}
		observe := func(id, kind, identity string, total, free int64, evidence string) {
			t.Helper()
			if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: id, NodeID: "node", ProviderID: "gpu-provider", Kind: kind, StableIdentity: identity, Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
				t.Fatal(err)
			}
			at := time.Now().UTC()
			if err := store.RecordObservation(ctx, Observation{ResourceID: id, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free, Evidence: json.RawMessage(evidence)}); err != nil {
				t.Fatal(err)
			}
		}
		observe("ram", "ram", "physical-memory", 64<<30, 40<<30, `{}`)
		observe("pool", "disk", "lvm-thin:pve/data", 50<<30, 10<<30, `{"thin_pool":"pve/data"}`)
		evidence := `{}`
		if shared {
			evidence = `{"thin_pool":"pve/data"}`
		}
		observe("srv", "disk", "/srv", 400<<30, 100<<30, evidence)
		declareTestStore(t, store, machine.Store{ID: "srv-volatile", Class: machine.StoreVolatile, Node: "node", Root: "/srv/kairo-volatile", Filesystem: "/srv"})
		total, free := int64(400<<30), int64(100<<30)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "srv-volatile", ExecutorID: "ctr", Root: "/srv/kairo-volatile", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
		spec := schedulerExecutionSpec("container")
		spec.Image = testImagePin
		spec.Exclusive, spec.Checkpointable, spec.Preemptible = []ExclusiveRequest{}, false, false
		spec.Capacity.Disks = []DiskRequest{{ReserveBytes: 9 << 30}}
		e, _, err := store.SubmitExecution(ctx, spec)
		if err != nil {
			t.Fatal(err)
		}
		r, err := store.ReserveNext(ctx, "ctr")
		if err != nil {
			t.Fatal(err)
		}
		if shared {
			if r != nil {
				t.Fatalf("placed with 9 GiB of scratch and a 2 GiB root on a pool with 10 GiB free: %+v", r)
			}
			if reason, detail := waitOf(t, store, e.ID); reason != "insufficient_disk" || !strings.Contains(detail, "thin pool lvm-thin:pve/data") {
				t.Fatalf("wait %s %s", reason, detail)
			}
			continue
		}
		if r == nil || r.Execution.ID != e.ID {
			t.Fatalf("not placed with its scratch on a filesystem of its own: %+v", r)
		}
		var pool, srv int64
		if err := store.db.QueryRow(`SELECT COALESCE(SUM(quantity) FILTER (WHERE filesystem='lvm-thin:pve/data'),0),COALESCE(SUM(quantity) FILTER (WHERE filesystem='/srv'),0) FROM lease_items WHERE lease_id=$1 AND kind='disk'`, r.Lease.ID).Scan(&pool, &srv); err != nil || pool != 2<<30 || srv != 9<<30 {
			t.Fatalf("reserved %d in the pool and %d on /srv: %v", pool, srv, err)
		}
	}
}
