package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"kairo/internal/machine"
)

// A disk whose temperature reaches the hot threshold is hot (disk_hot) until
// it falls under the cool one (disk_cooled), not in between; its temperature
// is in the resource's usage, the history and the status of the store on it.
// A GPU's temperature makes nothing hot.
func TestADiskIsHotFromItsThresholdUntilItCools(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "F:")
	declareTestStore(t, store, machine.Store{ID: "f-scratch", Class: machine.StoreVolatile, Node: "node", Root: "F:/kairo", Filesystem: "F:"})
	store.SetThermalPolicy(ThermalPolicy{DiskHotC: 70, DiskCoolC: 60})
	ctx := context.Background()
	var diskID string
	if err := store.db.QueryRowContext(ctx, `SELECT id FROM resource_instances WHERE node_id='node' AND kind='disk' AND stable_identity='F:'`).Scan(&diskID); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	observe := func(id string, c float64) {
		t.Helper()
		at = at.Add(time.Minute)
		total, free := int64(1<<40), int64(1<<39)
		if err := store.RecordObservation(ctx, Observation{ResourceID: id, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano),
			TotalBytes: &total, FreeBytes: &free, TemperatureC: &c, Evidence: json.RawMessage(`{}`)}); err != nil {
			t.Fatal(err)
		}
	}
	state := func() (hot bool, events []string) {
		t.Helper()
		usage, err := store.ListResourceUsage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		hot = usage[diskID].HotSince != nil
		rows, err := store.db.QueryContext(ctx, `SELECT event_type FROM coordination_events WHERE aggregate_id=$1 AND event_type IN('disk_hot','disk_cooled') ORDER BY sequence`, diskID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var e string
			if err := rows.Scan(&e); err != nil {
				t.Fatal(err)
			}
			events = append(events, e)
		}
		return hot, events
	}
	for _, step := range []struct {
		c      float64
		hot    bool
		events int
	}{{55, false, 0}, {69.9, false, 0}, {70, true, 1}, {75, true, 1}, {62, true, 1}, {59.5, false, 2}, {65, false, 2}, {71, true, 3}} {
		observe(diskID, step.c)
		if hot, events := state(); hot != step.hot || len(events) != step.events {
			t.Fatalf("at %v C: hot %v, events %v; want hot %v, %d events", step.c, hot, events, step.hot, step.events)
		}
	}
	if _, events := state(); events[0] != "disk_hot" || events[1] != "disk_cooled" || events[2] != "disk_hot" {
		t.Fatalf("events %v", events)
	}
	usage, err := store.ListResourceUsage(ctx)
	if err != nil || usage[diskID].TemperatureC == nil || *usage[diskID].TemperatureC != 71 {
		t.Fatalf("usage %+v %v", usage[diskID], err)
	}
	var kept int
	if err := store.db.QueryRowContext(ctx, `SELECT count(*) FROM resource_history WHERE resource_id=$1 AND temperature_c IS NOT NULL`, diskID).Scan(&kept); err != nil || kept == 0 {
		t.Fatalf("history with temperatures: %d %v", kept, err)
	}
	stores, err := store.ListStoreStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range stores {
		if s.ID == "f-scratch" && (s.TemperatureC == nil || *s.TemperatureC != 71 || s.HotSince == nil) {
			t.Fatalf("store on the disk: %v %v", s.TemperatureC, s.HotSince)
		}
	}
	// a GPU as hot is no hot disk
	observe("gpu-0", 95)
	usage, _ = store.ListResourceUsage(ctx)
	if usage["gpu-0"].HotSince != nil || usage["gpu-0"].TemperatureC == nil {
		t.Fatalf("GPU: %+v", usage["gpu-0"])
	}
}
