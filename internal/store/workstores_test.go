package store

import (
	"encoding/json"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func storeChoiceCluster(t *testing.T) *planCluster {
	t.Helper()
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	for _, d := range []struct {
		fs          string
		total, free int64
	}{{"C:", 100, 10}, {"D:", 1000, 200}, {"E:", 4000, 1700}} {
		id := "a-disk-" + d.fs
		if err := c.store.UpsertResourceInstance(c.ctx, ResourceInstance{ID: id, NodeID: "a", ProviderID: "a-host", Kind: "disk", StableIdentity: d.fs, Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
			t.Fatal(err)
		}
		c.observe(id, d.total*gib, d.free*gib)
	}
	spec := machine.Spec{Nodes: []machine.Node{{ID: "a"}}, Stores: []machine.Store{
		{ID: "a-c", Class: machine.StoreVolatile, Node: "a", Root: "C:/vol", Filesystem: "C:"},
		{ID: "a-d", Class: machine.StoreVolatile, Node: "a", Root: "D:/vol", Filesystem: "D:"},
		{ID: "a-e", Class: machine.StoreVolatile, Node: "a", Root: "E:/vol", Filesystem: "E:"},
		{ID: "a-durable", Class: machine.StoreDurable, Node: "a", Root: "E:/durable", Filesystem: "E:"},
	}}
	if _, err := c.store.ApplyMachines(c.ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	for _, s := range spec.Stores {
		total, free := int64(1000*gib), int64(500*gib)
		if err := c.store.RecordStoreObservation(c.ctx, data.StoreObservation{StoreID: s.ID, ExecutorID: "exec-a", Root: s.Root, Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func withDisk(spec ExecutionSpec, bytes int64) ExecutionSpec {
	spec.Capacity.Disks = []DiskRequest{{ReserveBytes: bytes}}
	return spec
}

func TestAnExecutionThatNamesNoStoreGetsTheStoreWithTheMostRoom(t *testing.T) {
	c := storeChoiceCluster(t)
	c.submit(planSpec("small", "p1", 0, 1000, 1))
	if launch := c.start("exec-a"); launch.Store != "a-d" {
		t.Fatalf("small went to %q", launch.Store)
	}
	c.submit(withDisk(planSpec("big", "p1", 0, 1000, 1), 500*gib))
	if launch := c.start("exec-a"); launch.Store != "a-e" {
		t.Fatalf("big went to %q", launch.Store)
	}
	var store string
	if err := c.store.db.QueryRowContext(c.ctx, `SELECT l.store_id FROM leases l JOIN execution_requests e ON e.id=l.execution_id WHERE e.client_request_id='big'`).Scan(&store); err != nil || store != "a-e" {
		t.Fatalf("big's lease holds store %q: %v", store, err)
	}
	huge := c.submit(withDisk(planSpec("huge", "p1", 0, 1000, 1), 5000*gib))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(huge.ID); w.Reason != "insufficient_disk" || !strings.Contains(w.Message, "no volatile store has room") {
		t.Fatalf("huge waits for %+v", w)
	}
}

func TestAnExecutionGoesToTheStoreHoldingItsProjectsCache(t *testing.T) {
	c := storeChoiceCluster(t)
	first := c.submit(planSpec("first", "p1", 0, 1000, 1))
	if _, err := c.store.exec(c.ctx, `INSERT INTO project_caches(store_id,project_scope_id,root,executor_id,bytes,state,first_seen_at,measured_at) VALUES('a-c',$1,'C:/vol','exec-a',1073741824,'present',$2,$2)`, first.ProjectScopeID, now()); err != nil {
		t.Fatal(err)
	}
	if launch := c.start("exec-a"); launch.Store != "a-c" {
		t.Fatalf("first went to %q", launch.Store)
	}
	c.submit(planSpec("other", "p2", 0, 1000, 1))
	if launch := c.start("exec-a"); launch.Store != "a-d" {
		t.Fatalf("another project went to %q", launch.Store)
	}
}
