package store

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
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

func TestARenameAtADeclaredVNIIsRefusedAndAStoppedDaemonHasNoManagementAddress(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16", DaemonNode: "d", Reflectors: []string{"d", "nobody"},
		Networks: []FabricNetwork{{Name: ManagementNetwork, VNI: 10001, Prefix: "10.210.1.0/24", HostsOnly: true}}}
	for i, node := range []string{"d", "a"} {
		c.node(node, 0, 16000, 64, 500)
		if _, err := c.store.SyncFabric(c.ctx, node, plan, FabricSelf{PublicKey: fabricKey(byte('a' + i)), ListenPort: 51820, Routing: true}); err != nil {
			t.Fatal(err)
		}
	}
	renamed := plan
	renamed.Networks = []FabricNetwork{{Name: "mgmt", VNI: 10001, Prefix: "10.210.1.0/24", HostsOnly: true}}
	view, err := c.store.SyncFabric(c.ctx, "a", renamed, FabricSelf{PublicKey: fabricKey('b'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(view.Problems, "\n"), "stay as first made") {
		t.Fatalf("a rename at the same VNI was not refused: %q", view.Problems)
	}
	if !strings.Contains(strings.Join(view.Problems, "\n"), "fabric.reflectors: nobody") {
		t.Fatalf("an unknown reflector was not reported: %q", view.Problems)
	}
	kept := false
	for _, seg := range view.Segments {
		if seg.VNI == 10001 && seg.Name == ManagementNetwork && seg.HostAddress == "10.210.1.2/24" {
			kept = true
		}
	}
	if !kept {
		t.Fatalf("the network or a's address did not survive the refused rename: %+v", view.Segments)
	}
	if view.Routing == nil || view.Routing.Reflector {
		t.Fatalf("a is a reflector though only d is declared: %+v", view.Routing)
	}
	if view.Management != "10.210.1.1" {
		t.Fatalf("management %q", view.Management)
	}
	if _, err := c.store.SyncFabric(c.ctx, "d", plan, FabricSelf{PublicKey: fabricKey('a'), ListenPort: 51820, Routing: false}); err != nil {
		t.Fatal(err)
	}
	view, err = c.store.SyncFabric(c.ctx, "a", plan, FabricSelf{PublicKey: fabricKey('b'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	if view.Management != "" {
		t.Fatalf("a daemon that stopped routing still names a management address: %q", view.Management)
	}
}

func TestTheDaemonIsOnTheWorkloadNetworkAndOnlyMembersAreToldManagement(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16", DaemonNode: "d", Reflectors: []string{"typo-1", "typo-2"},
		Networks: []FabricNetwork{{Name: ManagementNetwork, VNI: 10001, Prefix: "10.210.1.0/24", HostsOnly: true}}}
	views := map[string]FabricView{}
	for i, node := range []string{"d", "a", "plain"} {
		c.node(node, 0, 16000, 64, 500)
		view, err := c.store.SyncFabric(c.ctx, node, plan, FabricSelf{PublicKey: fabricKey(byte('a' + i)), ListenPort: 51820, Endpoints: []string{"192.0.2.1:51820"}, Routing: node != "plain"})
		if err != nil {
			t.Fatal(err)
		}
		views[node] = view
	}
	stamp := now()
	for _, pair := range [][2]string{{"d", "a"}, {"a", "d"}} {
		if err := c.store.RecordFabricLinks(c.ctx, pair[0], FabricLinksReport{Peers: []FabricPeerSeen{{Node: pair[1], Path: FabricPathDirect, HandshakeAt: stamp}}}); err != nil {
			t.Fatal(err)
		}
	}
	again, err := c.store.SyncFabric(c.ctx, "a", plan, FabricSelf{PublicKey: fabricKey('b'), ListenPort: 51820, Endpoints: []string{"192.0.2.1:51820"}, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	onWorkload := false
	for _, seg := range views["d"].Segments {
		if seg.Purpose == "service" && seg.HostAddress != "" {
			onWorkload = true
		}
	}
	if !onWorkload {
		t.Fatalf("the daemon is not on the workload network: %+v", views["d"].Segments)
	}
	if again.Management != "10.210.1.1" {
		t.Fatalf("a member is not told the daemon's management address: %q", again.Management)
	}
	plainAgain, err := c.store.SyncFabric(c.ctx, "plain", plan, FabricSelf{PublicKey: fabricKey('c'), ListenPort: 51820, Routing: false})
	if err != nil {
		t.Fatal(err)
	}
	if plainAgain.Management != "" {
		t.Fatalf("a node off the management network is told its address: %q", plainAgain.Management)
	}
	if again.Routing == nil || len(again.Routing.Reflectors) == 0 {
		t.Fatalf("declared reflectors that are all unknown left no reflectors: %+v", again.Routing)
	}
	if !strings.Contains(strings.Join(again.Problems, "\n"), "typo-1, typo-2") {
		t.Fatalf("the unknown reflectors were not reported: %q", again.Problems)
	}

	moved := plan
	moved.Networks = []FabricNetwork{{Name: ManagementNetwork, VNI: 10001, Prefix: "10.210.7.0/24", HostsOnly: true}}
	c.node("late", 0, 16000, 64, 500)
	late, err := c.store.SyncFabric(c.ctx, "late", moved, FabricSelf{PublicKey: fabricKey('l'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	joined := false
	for _, seg := range late.Segments {
		if seg.VNI == 10001 && seg.Subnet == "10.210.1.0/24" && seg.HostAddress != "" {
			joined = true
		}
	}
	if !joined || len(late.Problems) == 0 {
		t.Fatalf("a node joining while the change is refused is not on the kept network: %+v %q", late.Segments, late.Problems)
	}
}

func TestTheDaemonKeepsTheWorkloadNetworkAndAMovedVNIStillAdmitsNodes(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16",
		Networks: []FabricNetwork{{Name: ManagementNetwork, VNI: 10001, Prefix: "10.210.1.0/24", HostsOnly: true}}}
	c.node("d", 0, 16000, 64, 500)
	before, err := c.store.SyncFabric(c.ctx, "d", plan, FabricSelf{PublicKey: fabricKey('a'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	onWorkload := func(v FabricView) bool {
		for _, seg := range v.Segments {
			if seg.Purpose == "service" {
				return true
			}
		}
		return false
	}
	if !onWorkload(before) {
		t.Fatal("setup: d is not on the workload network while it is no daemon")
	}
	plan.DaemonNode = "d"
	after, err := c.store.SyncFabric(c.ctx, "d", plan, FabricSelf{PublicKey: fabricKey('a'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	if !onWorkload(after) {
		t.Fatalf("the daemon left the workload network: %+v", after.Segments)
	}
	moved := plan
	moved.Networks = []FabricNetwork{{Name: ManagementNetwork, VNI: 10005, Prefix: "10.210.1.0/24", HostsOnly: true}}
	c.node("late", 0, 16000, 64, 500)
	late, err := c.store.SyncFabric(c.ctx, "late", moved, FabricSelf{PublicKey: fabricKey('l'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	joined := false
	for _, seg := range late.Segments {
		if seg.VNI == 10001 && seg.HostAddress != "" {
			joined = true
		}
	}
	if !joined || len(late.Problems) == 0 {
		t.Fatalf("a node joining while a VNI change is refused is not on the kept network: %+v %q", late.Segments, late.Problems)
	}
}

func TestAVNIMovedOntoAnotherNetworkAdmitsNodesOnlyToItsOwn(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16", Networks: []FabricNetwork{
		{Name: ManagementNetwork, VNI: 10001, Prefix: "10.210.1.0/24", HostsOnly: true},
		{Name: "lab", VNI: 10005, Prefix: "10.210.5.0/24"},
	}}
	c.node("a", 0, 16000, 64, 500)
	if _, err := c.store.SyncFabric(c.ctx, "a", plan, FabricSelf{PublicKey: fabricKey('a'), ListenPort: 51820, Routing: true}); err != nil {
		t.Fatal(err)
	}
	clash := plan
	clash.Networks = []FabricNetwork{
		{Name: ManagementNetwork, VNI: 10005, Prefix: "10.210.1.0/24", HostsOnly: true},
		{Name: "lab", VNI: 10005, Prefix: "10.210.5.0/24"},
	}
	c.node("late", 0, 16000, 64, 500)
	view, err := c.store.SyncFabric(c.ctx, "late", clash, FabricSelf{PublicKey: fabricKey('l'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	var onManagement bool
	for _, seg := range view.Segments {
		if seg.VNI == 10001 && seg.Name == ManagementNetwork && seg.HostAddress != "" {
			onManagement = true
		}
	}
	var member int
	if err := c.store.db.QueryRowContext(c.ctx, `SELECT count(*) FROM fabric_segment_members WHERE vni=10005 AND node_id='late'`).Scan(&member); err != nil {
		t.Fatal(err)
	}
	if !onManagement || len(view.Problems) == 0 {
		t.Fatalf("the late node is not on the kept management network: %+v %q", view.Segments, view.Problems)
	}
	if member != 1 {
		t.Fatalf("lab's own declaration should still admit the late node to lab (members %d)", member)
	}
}

func TestAnAttemptIsHandedTheDaemonsWorkloadAddressOnlyWhileItsCertificateNamesIt(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16", DaemonNode: "d"}
	var daemonAt string
	for i, node := range []string{"d", "a"} {
		c.node(node, 0, 16000, 64, 500)
		view, err := c.store.SyncFabric(c.ctx, node, plan, FabricSelf{PublicKey: fabricKey(byte('a' + i)), ListenPort: 51820, Routing: true})
		if err != nil {
			t.Fatal(err)
		}
		for _, seg := range view.Segments {
			if node == "d" && seg.Purpose == "service" {
				daemonAt, _, _ = strings.Cut(seg.HostAddress, "/")
			}
		}
	}
	if daemonAt == "" {
		t.Fatal("setup: the daemon has no workload address")
	}
	if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-a", NodeID: "a", Kind: "incus", Enabled: true, Attributes: json.RawMessage(`{"site":"a","pool":"all","runtime":"incus"}`)}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, c.store, "a", "exec-a")
	named := false
	c.store.SetDaemonAPI("d", 7474, func(address string) bool { return named && address == daemonAt })
	spec := planSpec("serve", "p1", 0)
	spec.Image = testImagePin
	c.submit(spec)
	reservation := c.reserve("exec-a")
	if reservation == nil {
		t.Fatal("nothing to reserve")
	}
	if err := c.store.MarkLeasePrepared(c.ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := c.store.AuthorizeLaunch(c.ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if launch.Service == nil || launch.Service.API != "" {
		t.Fatalf("an API address handed while the certificate does not name it: %+v", launch.Service)
	}
	named = true
	again, err := c.store.AuthorizeLaunch(c.ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if again.Service == nil || again.Service.API != daemonAt+":7474" {
		t.Fatalf("the daemon's workload API address was not handed on the re-issued launch: %+v (daemon at %s)", again.Service, daemonAt)
	}
}

func TestAnAttemptIsHandedItsNodesEgressGatewayOnlyWhileTheEgressIsReadyAndItsProjectIsOffTheLAN(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16", DaemonNode: "d"}
	sync := func(node string, key byte, egress *FabricEgress) FabricView {
		t.Helper()
		view, err := c.store.SyncFabric(c.ctx, node, plan, FabricSelf{PublicKey: fabricKey(key), ListenPort: 51820, Routing: true, Egress: egress})
		if err != nil {
			t.Fatal(err)
		}
		return view
	}
	for i, node := range []string{"d", "a"} {
		c.node(node, 0, 16000, 64, 500)
		sync(node, byte('a'+i), nil)
	}
	view := sync("a", 'b', &FabricEgress{Problem: "the uplink has no address yet"})
	var host string
	for _, seg := range view.Segments {
		if seg.Purpose == "service" {
			host = seg.HostAddress
		}
	}
	if view.Egress == "" || view.Egress == host || !strings.HasPrefix(view.Egress, "10.210.0.") {
		t.Fatalf("egress address %q beside host address %q", view.Egress, host)
	}
	gateway, _, _ := strings.Cut(view.Egress, "/")
	if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-a", NodeID: "a", Kind: "incus", Enabled: true, Attributes: json.RawMessage(`{"site":"a","pool":"all","runtime":"incus"}`)}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, c.store, "a", "exec-a")
	spec := planSpec("serve", "p1", 0)
	spec.Image = testImagePin
	c.submit(spec)
	reservation := c.reserve("exec-a")
	if reservation == nil {
		t.Fatal("nothing to reserve")
	}
	if err := c.store.MarkLeasePrepared(c.ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	gatewayOf := func() string {
		t.Helper()
		launch, err := c.store.AuthorizeLaunch(c.ctx, reservation)
		if err != nil {
			t.Fatal(err)
		}
		if launch.Service == nil {
			t.Fatal("no service launch")
		}
		return launch.Service.Gateway
	}
	if got := gatewayOf(); got != "" {
		t.Fatalf("a gateway handed while the egress is not ready and no project is off the LAN: %q", got)
	}
	c.store.SetAttemptsOffLAN([]string{"p1"})
	if got := gatewayOf(); got != "" {
		t.Fatalf("a gateway handed while the egress is not ready: %q", got)
	}
	if again := sync("a", 'b', &FabricEgress{Ready: true}); again.Egress != view.Egress {
		t.Fatalf("the egress address moved: %q, was %q", again.Egress, view.Egress)
	}
	if got := gatewayOf(); got != gateway {
		t.Fatalf("gateway %q, want %q", got, gateway)
	}
	c.store.SetAttemptsOffLAN([]string{"other"})
	if got := gatewayOf(); got != "" {
		t.Fatalf("a gateway handed to a project not off the LAN: %q", got)
	}
	c.store.SetAttemptsOffLAN([]string{"*"})
	if _, err := c.store.testExec(`UPDATE fabric_nodes SET egress_reported_at=$1 WHERE node_id='a'`, time.Now().Add(-10*time.Minute).UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if got := gatewayOf(); got != "" {
		t.Fatalf("a gateway handed on a stale egress report: %q", got)
	}
	if gone := sync("a", 'b', nil); gone.Egress != "" {
		t.Fatalf("an egress address named once the node stopped reporting one: %q", gone.Egress)
	}
	if got := gatewayOf(); got != "" {
		t.Fatalf("a gateway handed with no egress: %q", got)
	}
	if back := sync("a", 'b', &FabricEgress{Ready: true}); back.Egress != view.Egress {
		t.Fatalf("the egress address was given up while running attempts may still route through it: %q, was %q", back.Egress, view.Egress)
	}
}
