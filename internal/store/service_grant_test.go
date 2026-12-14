package store

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestAServiceGrantIsRefusedOnceItsAttemptHasEnded(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-a", NodeID: "a", Kind: "incus", Enabled: true,
		Attributes: json.RawMessage(`{"site":"a","pool":"all","runtime":"incus","pack_addr":"192.0.2.1:7475"}`)}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, c.store, "a", "exec-a")
	spec := planSpec("serve", "p1", 0)
	spec.Image = testImagePin
	spec.Ports = []Port{{Container: 8300, Host: 18300}}
	c.submit(spec)
	launch := c.start("exec-a")
	endpoints, err := c.store.ServiceEndpoints(c.ctx, "p1", "serve", 8300)
	if err != nil || len(endpoints) != 1 {
		t.Fatalf("endpoints %+v %v", endpoints, err)
	}
	live, err := c.store.GrantService(c.ctx, endpoints[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.AuthorizeService(c.ctx, "a", launch.Attempt.ID, 18300, live); err != nil {
		t.Fatalf("a grant of a running attempt: %v", err)
	}
	late, err := c.store.GrantService(c.ctx, endpoints[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := c.store.RecordTerminal(c.ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	if target, err := c.store.AuthorizeService(c.ctx, "a", launch.Attempt.ID, 18300, late); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("a grant used after its attempt ended reaches %q (%v): whatever binds that port next would get the request", target, err)
	}
}
