package store

import (
	"strings"
	"testing"
)

func TestADeclaredNetworkIsOnEveryRoutingNodeWithAHostAddress(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16", DaemonNode: "d",
		Networks: []FabricNetwork{{Name: ManagementNetwork, VNI: 10001, Prefix: "10.210.1.0/24", HostsOnly: true}}}
	for _, node := range []string{"d", "a", "plain"} {
		c.node(node, 0, 16000, 64, 500)
	}
	views := map[string]FabricView{}
	for i, node := range []string{"d", "a", "plain"} {
		view, err := c.store.SyncFabric(c.ctx, node, plan, FabricSelf{PublicKey: fabricKey(byte('a' + i)), ListenPort: 51820, Routing: node != "plain"})
		if err != nil {
			t.Fatal(err)
		}
		views[node] = view
	}
	hostOn := func(view FabricView) (string, bool) {
		for _, seg := range view.Segments {
			if seg.Purpose == "network" && seg.Name == ManagementNetwork && seg.VNI == 10001 && seg.Subnet == "10.210.1.0/24" {
				return seg.HostAddress, seg.HostsOnly
			}
		}
		return "", false
	}
	if host, only := hostOn(views["d"]); host != "10.210.1.1/24" || !only {
		t.Fatalf("the daemon's node on the management network: %q %v (%+v)", host, only, views["d"].Segments)
	}
	if host, _ := hostOn(views["a"]); host != "10.210.1.2/24" {
		t.Fatalf("a's address on the management network: %q", host)
	}
	if host, _ := hostOn(views["plain"]); host != "" {
		t.Fatalf("a node that does not route is on the network: %q", host)
	}
	again, err := c.store.SyncFabric(c.ctx, "a", plan, FabricSelf{PublicKey: fabricKey('b'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	if again.Management != "10.210.1.1" {
		t.Fatalf("the daemon's management address in the view: %q", again.Management)
	}
	if host, _ := hostOn(again); host != "10.210.1.2/24" {
		t.Fatalf("a's address changed on a second sync: %q", host)
	}

	moved := plan
	moved.Networks = []FabricNetwork{{Name: ManagementNetwork, VNI: 10001, Prefix: "10.210.2.0/24"}, {Name: "lab", VNI: 10003, Prefix: "10.210.0.0/24"}, {Name: "taken", VNI: 10002, Prefix: "10.210.9.0/24"}}
	if _, err := c.store.CreateFabricSegment(c.ctx, plan.SegmentPrefix, []string{"a"}, 0); err != nil {
		t.Fatal(err)
	}
	view, err := c.store.SyncFabric(c.ctx, "a", moved, FabricSelf{PublicKey: fabricKey('b'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatalf("a declaration problem broke the whole sync: %v", err)
	}
	all := strings.Join(view.Problems, "\n")
	if len(view.Problems) != 3 || !strings.Contains(all, "stay as first made") || !strings.Contains(all, "its name or its subnet") || !strings.Contains(all, "already a manual segment") {
		t.Fatalf("problems %q", view.Problems)
	}
	if host, _ := hostOn(view); host != "10.210.1.2/24" {
		t.Fatalf("the network did not stay on its first prefix when the move was refused: %+v", view.Segments)
	}

	none := plan
	none.Networks = nil
	view, err = c.store.SyncFabric(c.ctx, "a", none, FabricSelf{PublicKey: fabricKey('b'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, seg := range view.Segments {
		if seg.Purpose == "network" {
			t.Fatalf("an undeclared network stays: %+v", seg)
		}
	}
	if view.Management != "" {
		t.Fatalf("a management address without a management network: %q", view.Management)
	}
	if err := c.store.DeleteFabricSegment(c.ctx, 10001); err == nil {
		t.Fatal("a gone network deleted again")
	}
}

func TestDeclaredReflectorsAreTheOnlyReflectors(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16", Reflectors: []string{"b", "gone"}}
	addresses := map[string]string{}
	for i, node := range []string{"a", "b", "c"} {
		c.node(node, 0, 16000, 64, 500)
		view, err := c.store.SyncFabric(c.ctx, node, plan, FabricSelf{PublicKey: fabricKey(byte('a' + i)), ListenPort: 51820, Endpoints: []string{"192.0.2.1:51820"}, Routing: true})
		if err != nil {
			t.Fatal(err)
		}
		addresses[node] = view.Address
	}
	for _, node := range []string{"a", "b", "c"} {
		view, err := c.store.SyncFabric(c.ctx, node, plan, FabricSelf{PublicKey: fabricKey(byte('a' + node[0] - 'a')), ListenPort: 51820, Endpoints: []string{"192.0.2.1:51820"}, Routing: true})
		if err != nil {
			t.Fatal(err)
		}
		if view.Routing == nil || len(view.Routing.Reflectors) != 1 || view.Routing.Reflectors[0] != addresses["b"] || view.Routing.Reflector != (node == "b") {
			t.Fatalf("%s: routing %+v (b is %s)", node, view.Routing, addresses["b"])
		}
	}
}
