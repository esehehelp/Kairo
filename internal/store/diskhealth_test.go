package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestADiskIsWarnedOfOnceItsHealthWorsens(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/")
	ctx := context.Background()
	var resourceID string
	if err := store.db.QueryRow(`SELECT id FROM resource_instances WHERE node_id='node' AND kind='disk' AND stable_identity='/'`).Scan(&resourceID); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	observe := func(disks string) {
		t.Helper()
		at = at.Add(time.Second)
		total, free := int64(100<<30), int64(50<<30)
		if err := store.RecordObservation(ctx, Observation{ResourceID: resourceID, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano),
			TotalBytes: &total, FreeBytes: &free, Evidence: json.RawMessage(`{"disks":[` + disks + `]}`)}); err != nil {
			t.Fatal(err)
		}
	}
	alert := func() string {
		t.Helper()
		alerts, err := store.ControlAlerts(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range alerts {
			if a.Kind == AlertDiskHealth && a.NodeID == "node" && a.Subject == "nvme0n1" {
				return a.Message
			}
		}
		return ""
	}
	disk := func(fields string) string {
		return `{"disk":"nvme0n1","model":"Samsung SSD 960 EVO 500GB","watched":true` + fields + `}`
	}
	observe(disk(`,"percentage_used":51,"media_errors":1,"available_spare":100,"spare_threshold":10`))
	if a := alert(); a != "" {
		t.Fatalf("a disk as Kairo first saw it warned of: %q", a)
	}
	observe(disk(`,"percentage_used":51,"media_errors":3,"available_spare":100,"spare_threshold":10`))
	if a := alert(); !strings.Contains(a, "3 media errors (1 when Kairo first saw it)") || !strings.Contains(a, "Samsung SSD 960 EVO") {
		t.Fatalf("media errors grown: %q", a)
	}
	observe(`{"disk":"nvme0n1","temperature_c":40}`)
	if a := alert(); a == "" {
		t.Fatal("a report without health cleared the warning")
	}
	observe(disk(`,"percentage_used":93,"media_errors":1,"available_spare":5,"spare_threshold":10,"io_errors_day":2,"stalls_day":1,"last_problem":"2026-12-03T00:00:00Z an I/O took more than 30 s"`))
	a := alert()
	for _, want := range []string{"93% of its rated endurance used", "spare 5% under its threshold 10%", "2 I/O errors in the last day", "1 I/Os took more than 30 s", "last: 2026-12-03T00:00:00Z an I/O took more than 30 s"} {
		if !strings.Contains(a, want) {
			t.Fatalf("%q lacks %q", a, want)
		}
	}
	if strings.Contains(a, "media errors") {
		t.Fatalf("media errors back at the first count still warned of: %q", a)
	}
	observe(disk(`,"percentage_used":51,"media_errors":1,"available_spare":100,"spare_threshold":10`))
	if a := alert(); a != "" {
		t.Fatalf("a healthy disk still warned of: %q", a)
	}
	var events int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM coordination_events WHERE event_type IN('disk_health_problem','disk_health_cleared')`).Scan(&events); err != nil || events != 2 {
		t.Fatalf("events %d %v", events, err)
	}
}
