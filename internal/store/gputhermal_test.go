package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestAGPUThermallyThrottledForFiveMinutesIsMarkedHotAndToldAbout(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	start := time.Now().UTC().Add(time.Minute)
	poll := func(at time.Time, reasons int64) {
		t.Helper()
		total, free := int64(24<<30), int64(20<<30)
		temp := 86.0
		clock := int64(1777)
		resources := []ResourceInstance{{ID: "gpu-0", NodeID: "node", ProviderID: "gpu-provider", Kind: "gpu", StableIdentity: "GPU-0", Binding: json.RawMessage(`{}`)}}
		observations := []Observation{{ResourceID: "gpu-0", ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free,
			TemperatureC: &temp, Device: &DeviceSample{EventReasons: &reasons, SMClockMHz: &clock}}}
		if err := store.ApplyObservationBatch(ctx, "gpu-provider", resources, observations, nil); err != nil {
			t.Fatal(err)
		}
	}
	hot := func() (*string, *string) {
		t.Helper()
		var throttle, hot *string
		if err := store.db.QueryRow(`SELECT throttle_since,hot_since FROM resource_instances WHERE id='gpu-0'`).Scan(&throttle, &hot); err != nil {
			t.Fatal(err)
		}
		return throttle, hot
	}
	poll(start, 0x4)
	if throttle, h := hot(); throttle != nil || h != nil {
		t.Fatal("a power cap taken as heat")
	}
	poll(start.Add(time.Minute), 0x20)
	poll(start.Add(4*time.Minute), 0x20|0x4)
	if throttle, h := hot(); throttle == nil || h != nil {
		t.Fatalf("marked before five minutes: %v %v", throttle, h)
	}
	poll(start.Add(7*time.Minute), 0x40)
	throttle, h := hot()
	if h == nil || *h != *throttle || eventCount(t, store, "gpu_throttled") != 1 {
		t.Fatalf("not marked after five minutes: %v %v %d", throttle, h, eventCount(t, store, "gpu_throttled"))
	}
	usage, err := store.ListResourceUsage(ctx)
	if err != nil || usage["gpu-0"].HotSince == nil {
		t.Fatalf("not shown hot: %+v %v", usage["gpu-0"], err)
	}
	poll(start.Add(8*time.Minute), 0)
	if throttle, h := hot(); throttle != nil || h != nil || eventCount(t, store, "gpu_throttle_ended") != 1 {
		t.Fatalf("not cleared: %v %v", throttle, h)
	}
}
