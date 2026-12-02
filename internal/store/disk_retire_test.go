package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
)

func reportDisks(t *testing.T, s *Store, providerID, nodeID string, observed []string, unmounted ...string) {
	t.Helper()
	var resources []ResourceInstance
	var observations []Observation
	stamp := time.Now().UTC()
	total, free := int64(100<<30), int64(50<<30)
	for i, filesystem := range append(append([]string{}, observed...), unmounted...) {
		id := nodeID + "-disk-" + filesystem
		resources = append(resources, ResourceInstance{ID: id, NodeID: nodeID, ProviderID: providerID, Kind: "disk", StableIdentity: filesystem, Binding: json.RawMessage(`{}`), AdminState: "enabled"})
		if i < len(observed) {
			observations = append(observations, Observation{ResourceID: id, ObservedAt: stamp.Format(time.RFC3339Nano), ValidUntil: stamp.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free})
		}
	}
	if err := s.ApplyObservationBatch(context.Background(), providerID, resources, observations, nil); err != nil {
		t.Fatal(err)
	}
}

func diskAdminState(t *testing.T, s *Store, id string) string {
	t.Helper()
	var state string
	if err := s.db.QueryRowContext(context.Background(), `SELECT admin_state FROM resource_instances WHERE id=$1`, id).Scan(&state); err != nil {
		t.Fatal(err)
	}
	return state
}

func resourceEvents(t *testing.T, s *Store, eventType, id string) int {
	t.Helper()
	var n int
	if err := s.db.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM coordination_events WHERE event_type=$1 AND aggregate_id=$2`, eventType, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestADiskItsFilesystemProviderNoLongerReportsIsRetiredUntilReportedAgain(t *testing.T) {
	s := openCoordinationStore(t)
	setupSchedulerInventory(t, s)
	ctx := context.Background()
	if err := s.UpsertProvider(ctx, "node-fs", "node", "filesystem", nil); err != nil {
		t.Fatal(err)
	}
	reportDisks(t, s, "node-fs", "node", []string{"D:", "E:", "F:"})
	if err := s.SetResourceAdminState(ctx, "node-disk-F:", "quarantined", "operator"); err != nil {
		t.Fatal(err)
	}

	reportDisks(t, s, "node-fs", "node", []string{"D:"})
	if got := diskAdminState(t, s, "node-disk-E:"); got != "retired" {
		t.Fatalf("E: is %s", got)
	}
	if got := diskAdminState(t, s, "node-disk-F:"); got != "quarantined" {
		t.Fatalf("F: is %s", got)
	}
	if n := resourceEvents(t, s, "resource_retired", "node-disk-E:"); n != 1 {
		t.Fatalf("%d resource_retired events", n)
	}
	resources, err := s.ListResourceStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range resources {
		if r.ID == "node-disk-E:" && r.DerivedState != "retired" {
			t.Fatalf("E: shows as %s", r.DerivedState)
		}
	}
	on := machine.Store{ID: "e-scratch", Class: machine.StoreVolatile, Node: "node", Root: "E:/kairo", Filesystem: "E:"}
	if _, err := s.ApplyMachines(ctx, storesSpec(on), false); err == nil || !strings.Contains(err.Error(), "filesystem E: is not a disk of node node (its disks: D:, F:)") {
		t.Fatalf("a store on a retired disk: %v", err)
	}

	reportDisks(t, s, "node-fs", "node", []string{"D:"}, "E:")
	if got := diskAdminState(t, s, "node-disk-E:"); got != "enabled" {
		t.Fatalf("E: reported again is %s", got)
	}
	if n := resourceEvents(t, s, "resource_returned", "node-disk-E:"); n != 1 {
		t.Fatalf("%d resource_returned events", n)
	}
	if _, err := s.ApplyMachines(ctx, storesSpec(on), false); err != nil {
		t.Fatalf("a store on a disk reported again: %v", err)
	}
}

func TestADiskALiveLeaseHoldsIsNotRetired(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	if err := c.store.UpsertProvider(c.ctx, "a-fs", "a", "filesystem", nil); err != nil {
		c.t.Fatal(err)
	}
	reportDisks(t, c.store, "a-fs", "a", []string{"/data", "/old"})
	spec := planSpec("write", "p1", 0, 1000, 1)
	spec.Capacity.Disks = []DiskRequest{{Filesystem: "/data", ReserveBytes: 1 << 30}}
	c.submit(spec)
	c.start("exec-a")

	reportDisks(t, c.store, "a-fs", "a", nil)
	if got := diskAdminState(t, c.store, "a-disk-/data"); got != "enabled" {
		t.Fatalf("the leased disk is %s", got)
	}
	if got := diskAdminState(t, c.store, "a-disk-/old"); got != "retired" {
		t.Fatalf("the free disk is %s", got)
	}
	if got := diskAdminState(t, c.store, "a-disk"); got != "enabled" {
		t.Fatalf("the host provider's disk is %s", got)
	}
}
