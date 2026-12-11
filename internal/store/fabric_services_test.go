package store

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestAContainerAttemptIsOnTheServiceSegmentAndReachedAtItsAddress(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16"}
	hosts := map[string]string{}
	for i, node := range []string{"a", "b"} {
		c.node(node, 0, 16000, 64, 500)
		if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-" + node, NodeID: node, Kind: "incus", Enabled: true,
			Attributes: json.RawMessage(`{"site":"` + node + `","pool":"all","runtime":"incus","pack_addr":"192.0.2.` + string(rune('1'+i)) + `:7475"}`)}); err != nil {
			t.Fatal(err)
		}
		usableScratch(t, c.store, node, "exec-"+node)
		view, err := c.store.SyncFabric(c.ctx, node, plan, FabricSelf{PublicKey: fabricKey(byte('a' + i)), ListenPort: 51820, Routing: true})
		if err != nil {
			t.Fatal(err)
		}
		for _, seg := range view.Segments {
			if seg.Purpose == "service" {
				hosts[node] = seg.HostAddress
			}
		}
	}
	if hosts["a"] != "10.210.0.1/24" || hosts["b"] != "10.210.0.2/24" {
		t.Fatalf("the hosts' addresses on the service segment: %v", hosts)
	}

	spec := planSpec("serve", "p1", 0)
	spec.Image = testImagePin
	spec.Ports = []Port{{Container: 8300, Host: 18300}}
	c.submit(spec)
	launch := c.start("exec-a")
	held := 4 * gib
	if err := c.store.RecordAttemptUsage(c.ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &held}); err != nil {
		t.Fatal(err)
	}
	if launch.Service == nil || launch.Service.Address != "10.210.0.3/24" || launch.Service.Subnet != "10.210.0.0/24" {
		t.Fatalf("the launch's service segment: %+v", launch.Service)
	}
	services, err := c.store.RunningServices(c.ctx)
	if err != nil || len(services) != 1 || services[0].Address != "10.210.0.3" || len(services[0].Ports) != 1 || services[0].Ports[0] != 8300 || services[0].Task != "serve" {
		t.Fatalf("running services: %+v %v", services, err)
	}
	endpoints, err := c.store.ServiceEndpoints(c.ctx, "p1", "serve", 8300)
	if err != nil || len(endpoints) != 1 || endpoints[0].Task != "serve" {
		t.Fatalf("endpoints %+v %v", endpoints, err)
	}
	token, err := c.store.GrantService(c.ctx, endpoints[0])
	if err != nil {
		t.Fatal(err)
	}
	target, err := c.store.AuthorizeService(c.ctx, "a", launch.Attempt.ID, 18300, token)
	if err != nil || target != "10.210.0.3:8300" {
		t.Fatalf("the agent is told to reach %q (%v)", target, err)
	}

	other := planSpec("serve-2", "p1", 0)
	other.Image = testImagePin
	c.submit(other)
	second := c.start("exec-b")
	if second.Service == nil || second.Service.Address != "10.210.0.4/24" {
		t.Fatalf("a second attempt on the segment: %+v", second.Service)
	}
	if err := c.store.RecordAttemptUsage(c.ctx, second.Attempt.ID, AttemptUsage{RAMBytes: &held}); err != nil {
		t.Fatal(err)
	}

	c.node("w", 0, 16000, 64, 500)
	if err := c.store.UpsertNode(c.ctx, Node{ID: "w", Name: "w", OS: "windows", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-w", NodeID: "w", Kind: "wslc", Enabled: true,
		Attributes: json.RawMessage(`{"site":"w","pool":"all","runtime":"wslc","pack_addr":"192.0.2.9:7475"}`)}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, c.store, "w", "exec-w")
	if _, err := c.store.SyncFabric(c.ctx, "w", plan, FabricSelf{PublicKey: fabricKey('w'), ListenPort: 51820, Routing: true}); err != nil {
		t.Fatal(err)
	}
	windows := planSpec("serve-w", "p1", 0)
	windows.Image = testImagePin
	windows.Ports = []Port{{Container: 8400, Host: 18400}}
	c.submit(windows)
	onWindows := c.start("exec-w")
	if onWindows.Service == nil {
		t.Fatal("the Windows attempt is not on the segment")
	}
	relayed, err := c.store.ServiceEndpoints(c.ctx, "p1", "serve-w", 8400)
	if err != nil || len(relayed) != 1 || relayed[0].NodeID != "a" || relayed[0].PackAddr != "192.0.2.1:7475" {
		t.Fatalf("a Windows attempt's port is relayed by %+v (%v)", relayed, err)
	}
	token, err = c.store.GrantService(c.ctx, relayed[0])
	if err != nil {
		t.Fatal(err)
	}
	address := strings.TrimSuffix(onWindows.Service.Address, "/24")
	if target, err := c.store.AuthorizeService(c.ctx, "a", onWindows.Attempt.ID, 18400, token); err != nil || target != address+":8400" {
		t.Fatalf("the relay is told to reach %q (%v)", target, err)
	}
}
