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

func (c *planCluster) volatileStore(node, id, root, filesystem string) {
	c.t.Helper()
	if _, err := c.store.ApplyMachines(c.ctx, machine.Spec{Nodes: []machine.Node{{ID: node}}, Stores: []machine.Store{{ID: id, Class: machine.StoreVolatile, Node: node, Root: root, Filesystem: filesystem}}}, false); err != nil {
		c.t.Fatal(err)
	}
	total, free := int64(1000*gib), int64(500*gib)
	if err := c.store.RecordStoreObservation(c.ctx, data.StoreObservation{StoreID: id, ExecutorID: "exec-" + node, Root: root, Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		c.t.Fatal(err)
	}
}

func usableScratch(t *testing.T, store *Store, node, executorID string) {
	t.Helper()
	ctx := context.Background()
	filesystem := "/scratch-" + node
	addTestDisk(t, store, node, filesystem)
	total, free := int64(1000*gib), int64(500*gib)
	at := time.Now().UTC()
	if err := store.RecordObservation(ctx, Observation{ResourceID: node + "-disk-" + filesystem, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Hour).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	d := machine.Store{ID: node + "-scratch", Class: machine.StoreVolatile, Node: node, Root: filesystem + "/kairo", Filesystem: filesystem}
	body, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO machine_stores(id,node_id,class,declaration_json,declared_at) VALUES($1,$2,'volatile',$3,$4) ON CONFLICT(id) DO NOTHING`, d.ID, node, string(body), now()); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: d.ID, ExecutorID: executorID, Root: d.Root, Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
}

func (c *planCluster) disk(node, filesystem string, total, free int64, evidence string) string {
	c.t.Helper()
	id := node + "-disk-" + filesystem
	if err := c.store.UpsertResourceInstance(c.ctx, ResourceInstance{ID: id, NodeID: node, ProviderID: node + "-host", Kind: "disk", StableIdentity: filesystem, Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
		c.t.Fatal(err)
	}
	at := time.Now().UTC()
	if evidence == "" {
		evidence = "{}"
	}
	if err := c.store.RecordObservation(c.ctx, Observation{ResourceID: id, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free, Evidence: json.RawMessage(evidence)}); err != nil {
		c.t.Fatal(err)
	}
	return id
}

func TestWhatRunningWorkHoldsOnItsStoreIsCountedOnceAgainstItsReservation(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 100)
	c.volatileStore("a", "a-vol", "/srv/vol", "/")
	c.submit(withDisk(planSpec("writer", "p1", 0, 1000, 1), 40*gib))
	writer := c.start("exec-a")
	if writer.Store != "a-vol" || writer.RunID == "" {
		t.Fatalf("writer on %q, run %q", writer.Store, writer.RunID)
	}
	stamp := now()
	if _, err := c.store.testExec(`INSERT INTO attempt_scratch(attempt_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at) VALUES($1,'a-vol','exec-a','/srv/vol','scratch/x','active',$2,$3,$3)`,
		writer.Attempt.ID, 30*gib, stamp); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`INSERT INTO run_outputs(run_id,store_id,executor_id,root,path,state,last_attempt_id,bytes,created_at,updated_at) VALUES($1,'a-vol','exec-a','/srv/vol','outputs/x','active',$2,$3,$4,$4)`,
		writer.RunID, writer.Attempt.ID, 7*gib, stamp); err != nil {
		t.Fatal(err)
	}
	history(t, c.store, "a-disk", 30*time.Minute, 100*gib)
	history(t, c.store, "a-disk", time.Minute, 63*gib)
	c.observe("a-disk", 100*gib, 63*gib)
	next := c.submit(withDisk(planSpec("next", "p2", 0, 1000, 1), 4*gib))
	c.expectReserved("exec-a", next)
}

func TestALowFilesystemStopsOnlyTheWorkThatUsesIt(t *testing.T) {
	c := storeChoiceCluster(t)
	c.disk("a", "F:", 1000*gib, gib, "")
	if _, err := c.store.ApplyMachines(c.ctx, machine.Spec{Nodes: []machine.Node{{ID: "a"}}, Stores: []machine.Store{
		{ID: "a-c", Class: machine.StoreVolatile, Node: "a", Root: "C:/vol", Filesystem: "C:"},
		{ID: "a-d", Class: machine.StoreVolatile, Node: "a", Root: "D:/vol", Filesystem: "D:"},
		{ID: "a-e", Class: machine.StoreVolatile, Node: "a", Root: "E:/vol", Filesystem: "E:"},
		{ID: "a-durable", Class: machine.StoreDurable, Node: "a", Root: "E:/durable", Filesystem: "E:"},
		{ID: "a-archive", Class: machine.StoreDurable, Node: "a", Root: "F:/archive", Filesystem: "F:"},
	}}, false); err != nil {
		t.Fatal(err)
	}
	c.observe("a-disk-C:", 100*gib, 2*gib)
	small := c.submit(planSpec("small", "p1", 0, 1000, 1))
	launch := c.start("exec-a")
	if launch.Execution.ID != small.ID || launch.Store == "a-c" {
		t.Fatalf("small went to %q", launch.Store)
	}
	c.observe("a-disk", 500*gib, 2*gib)
	other := c.submit(planSpec("other", "p1", 0, 1000, 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s with / under its watermark", r.Execution.ClientRequestID)
	}
	if w := c.wait(other.ID); w.Reason != "disk_low_watermark" || !strings.Contains(w.Message, "/ has 2.0 GiB free") || strings.Contains(w.Message, "F:") || strings.Contains(w.Message, "C:") {
		t.Fatalf("other waits for %+v", w)
	}
	var alerts int
	if err := c.store.db.QueryRow(`SELECT COUNT(*) FROM node_alerts WHERE node_id='a' AND kind='disk_low_watermark'`).Scan(&alerts); err != nil || alerts != 3 {
		t.Fatalf("alerts %d %v, want /, C: and F:", alerts, err)
	}
}

func TestScratchOnAFilesystemBehindAThinPoolIsReservedInThePool(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.disk("a", "/srv", 400*gib, 100*gib, `{"thin_pool":"pve/data"}`)
	c.disk("a", "lvm-thin:pve/data", 400*gib, 100*gib, `{"thin_pool":"pve/data"}`)
	c.volatileStore("a", "a-vol", "/srv/vol", "/srv")
	first := c.submit(withDisk(planSpec("first", "p1", 0, 1000, 1), 60*gib))
	r := c.expectReserved("exec-a", first)
	var fs string
	var bytes int64
	if err := c.store.db.QueryRow(`SELECT filesystem,quantity FROM lease_items WHERE lease_id=$1 AND kind='disk'`, r.Lease.ID).Scan(&fs, &bytes); err != nil || fs != "lvm-thin:pve/data" || bytes != 60*gib {
		t.Fatalf("scratch reserved on %q %d %v", fs, bytes, err)
	}
	c.disk("a", "lvm-thin:pve/data", 400*gib, 70*gib, `{"thin_pool":"pve/data"}`)
	second := c.submit(withDisk(planSpec("second", "p2", 0, 1000, 1), 30*gib))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s past the pool's room", r.Execution.ClientRequestID)
	}
	if w := c.wait(second.ID); w.Reason != "insufficient_disk" || !strings.Contains(w.Message, "thin pool lvm-thin:pve/data") {
		t.Fatalf("second waits for %+v", w)
	}
}
