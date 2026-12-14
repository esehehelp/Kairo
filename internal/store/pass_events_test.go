package store

import (
	"context"
	"testing"
	"time"
)

func TestAPassIsNotRunAgainForEventsThatChangeNoPlacement(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	waiting := c.submit(planSpec("big", "p1", 4))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s, asking for 4 GPUs of 1", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiting.ID); w.Reason == "" {
		t.Fatal("no wait recorded")
	}
	c.store.SetPassThrottle(2 * time.Second)
	ctx := context.Background()
	since, err := c.store.lastEvent(ctx)
	if err != nil {
		t.Fatal(err)
	}
	event := func(kind string) {
		t.Helper()
		if _, err := c.store.testExec(`INSERT INTO coordination_events(event_type,aggregate_type,aggregate_id,payload_json,created_at) VALUES($1,'object','obj_x','{}',$2)`, kind, now()); err != nil {
			t.Fatal(err)
		}
	}
	if work, err := c.store.planWork(ctx, "exec-a", false, since); err != nil || work {
		t.Fatalf("a pass with nothing new: %v %v", work, err)
	}
	event("copy_checked")
	event("device_setting_applied")
	if work, err := c.store.planWork(ctx, "exec-a", false, since); err != nil || work {
		t.Fatalf("a pass for a copy checked and a device setting applied: %v %v", work, err)
	}
	for _, kind := range []string{"copy_verified", "identified", "copy_shed", "scratch_deleted"} {
		from, err := c.store.lastEvent(ctx)
		if err != nil {
			t.Fatal(err)
		}
		event(kind)
		if work, err := c.store.planWork(ctx, "exec-a", false, from); err != nil || !work {
			t.Fatalf("no pass after %s, which can let waiting work start: %v %v", kind, work, err)
		}
	}
	since, err = c.store.lastEvent(ctx)
	if err != nil {
		t.Fatal(err)
	}
	event("lease_released")
	if work, err := c.store.planWork(ctx, "exec-a", false, since); err != nil || !work {
		t.Fatalf("no pass after a lease was released: %v %v", work, err)
	}
}
