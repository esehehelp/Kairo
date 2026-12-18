package store

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"kairo/internal/orchestration"
)

func TestAnAttemptIsShownOnlyTheServicesItMayReach(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16"}
	c.node("a", 0, 16000, 64, 500)
	if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-a", NodeID: "a", Kind: "incus", Enabled: true,
		Attributes: json.RawMessage(`{"site":"a","pool":"all","runtime":"incus","pack_addr":"192.0.2.1:7475"}`)}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, c.store, "a", "exec-a")
	if _, err := c.store.SyncFabric(c.ctx, "a", plan, FabricSelf{PublicKey: fabricKey('a'), ListenPort: 51820, Routing: true}); err != nil {
		t.Fatal(err)
	}
	run := func(name, project string, ports ...Port) *Launch {
		spec := planSpec(name, project, 0)
		spec.Image = testImagePin
		spec.Ports = ports
		c.submit(spec)
		launch := c.start("exec-a")
		held := gib
		if err := c.store.RecordAttemptUsage(c.ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &held}); err != nil {
			t.Fatal(err)
		}
		return launch
	}
	own := run("own", "p1", Port{Container: 8300, Host: 18300})
	run("shared", "p2", Port{Container: 8500, Host: 18500, Allow: []string{"project:p1"}}, Port{Container: 8501, Host: 18501})
	run("private", "p2", Port{Container: 8600, Host: 18600})
	ports := func(services []RunningService) map[string][]int {
		out := map[string][]int{}
		for _, s := range services {
			out[s.Project+"/"+s.Task] = s.Ports
		}
		return out
	}
	all, err := c.store.RunningServices(c.ctx)
	if err != nil || len(all) != 3 || !slices.Equal(ports(all)["p2/shared"], []int{8500, 8501}) {
		t.Fatalf("running services: %+v %v", all, err)
	}
	seen, err := c.store.RunningServicesFor(c.ctx, own.Attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	got := ports(seen)
	if len(got) != 2 || !slices.Equal(got["p1/own"], []int{8300}) || !slices.Equal(got["p2/shared"], []int{8500}) {
		t.Fatalf("an attempt of p1 is shown %v, want its own project's services and only the ports others allow it", got)
	}
	if _, err := c.store.RunningServicesFor(c.ctx, "att_unknown"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an unknown attempt: %v", err)
	}
}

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

func namedServiceProject(t *testing.T, c *planCluster, project, dns string) {
	t.Helper()
	body := "schema_version = 1\n[project]\nname = \"" + project + "\"\n[images.py]\nref = \"python:3.12\"\n" +
		"[[tasks]]\nname = \"serve-" + project + "\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"serve\"]\ncwd = \"/\"\nimage = \"py\"\ndns = \"" + dns + "\"\n" +
		"[[tasks.execution.ports]]\ncontainer = 8080\n[tasks.execution.executor]\nlabels = { pool = \"all\" }\n"
	v := projectSpec(t, body)
	v.Manifest.ImagePins = map[string]string{"py": testImagePin}
	v, err := orchestration.Normalize(v.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.ApplyProject(c.ctx, v); err != nil {
		t.Fatal(err)
	}
	if err := c.store.ReconcileProjectTasks(c.ctx); err != nil {
		t.Fatal(err)
	}
}

func TestTheNamesTheRunningAttemptsDeclareAreOnTheServiceSegmentOfEachNode(t *testing.T) {
	c := newPlanCluster(t)
	plan := FabricPlan{Prefix: "10.209.0.0/16", SegmentPrefix: "10.210.0.0/16"}
	sync := func(node string, i int) FabricSegment {
		t.Helper()
		view, err := c.store.SyncFabric(c.ctx, node, plan, FabricSelf{PublicKey: fabricKey(byte('a' + i)), ListenPort: 51820, Routing: true})
		if err != nil {
			t.Fatal(err)
		}
		for _, seg := range view.Segments {
			if seg.Purpose == "service" {
				return seg
			}
		}
		t.Fatalf("%s is not on the service segment: %+v", node, view.Segments)
		return FabricSegment{}
	}
	for i, node := range []string{"a", "b"} {
		c.node(node, 0, 16000, 64, 500)
		if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-" + node, NodeID: node, Kind: "incus", Enabled: true,
			Attributes: json.RawMessage(`{"site":"` + node + `","pool":"all","runtime":"incus","pack_addr":"192.0.2.` + string(rune('1'+i)) + `:7475"}`)}); err != nil {
			t.Fatal(err)
		}
		usableScratch(t, c.store, node, "exec-"+node)
		if seg := sync(node, i); len(seg.Names) != 0 {
			t.Fatalf("names before anything runs: %v", seg.Names)
		}
	}
	namedServiceProject(t, c, "p1", "chat")
	first := c.start("exec-a")
	namedServiceProject(t, c, "p2", "chat")
	second := c.start("exec-b")
	if first.Service == nil || first.Service.Nameserver != "10.210.0.1" || second.Service == nil || second.Service.Nameserver != "10.210.0.2" {
		t.Fatalf("the launches' nameservers: %+v %+v", first.Service, second.Service)
	}
	at := func(l *Launch) string { return strings.TrimSuffix(l.Service.Address, "/24") }
	want := map[string][]string{"chat.p1.kairo.local": {at(first)}, "chat.p2.kairo.local": {at(second)}}
	for i, node := range []string{"a", "b"} {
		if got := sync(node, i).Names; len(got) != 2 || !slices.Equal(got["chat.p1.kairo.local"], want["chat.p1.kairo.local"]) || !slices.Equal(got["chat.p2.kairo.local"], want["chat.p2.kairo.local"]) {
			t.Fatalf("names on %s: %v, want %v", node, got, want)
		}
	}
	if pol := sync("a", 0).Policy; pol == nil || pol.Mode != ServicePolicyCount || !slices.Equal(pol.Local, []string{at(first)}) || len(pol.Pairs) != 0 || len(pol.Hosts) != 2 {
		t.Fatalf("the policy on a, where p1 runs beside p2 on b: %+v", pol)
	}
	flow := ServiceFlow{VNI: first.Service.VNI, Src: at(second), Dst: at(first), Port: 8000, Packets: 3, Bytes: 180}
	for range 2 {
		if err := c.store.RecordFabricLinks(c.ctx, "a", FabricLinksReport{Peers: []FabricPeerSeen{}, ServiceFlows: []ServiceFlow{flow}}); err != nil {
			t.Fatal(err)
		}
	}
	flows, err := c.store.ListServiceFlows(c.ctx, time.Now().Add(-time.Hour))
	if err != nil || len(flows) != 1 || flows[0].Packets != 6 || flows[0].SrcLabel != "p2/serve-p2" || flows[0].DstLabel != "p1/serve-p1" || flows[0].NodeID != "a" {
		t.Fatalf("flows recorded: %+v %v", flows, err)
	}
	alerts, err := c.store.ControlAlerts(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(alerts, func(a ControlAlert) bool {
		return a.Kind == AlertServicePolicy && strings.Contains(a.Message, "p2/serve-p2 -> p1/serve-p1:8000 (6 packets)")
	}) {
		t.Fatalf("alerts: %+v", alerts)
	}
	recorded := flows[0]
	tx, err := c.store.beginWrite(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	earlier := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)
	if err = c.store.recordServiceFlowsTx(c.ctx, tx, "a", []ServiceFlow{flow}, earlier); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if flows, err = c.store.ListServiceFlows(c.ctx, time.Now().Add(-2*time.Hour)); err != nil || len(flows) != 1 || flows[0].Last != recorded.Last || flows[0].First != earlier || flows[0].Packets != 9 {
		t.Fatalf("a report seen an hour earlier, arriving late: %+v, before %+v: %v", flows, recorded, err)
	}
	if err := c.store.RecordFabricLinks(c.ctx, "a", FabricLinksReport{Peers: []FabricPeerSeen{}, ServiceFlows: []ServiceFlow{{VNI: flow.VNI, Src: "not an address", Dst: flow.Dst}, {VNI: 99, Src: flow.Src, Dst: flow.Dst, Port: 1}}}); err != nil {
		t.Fatalf("a report whose flows are unusable is refused whole: %v", err)
	}
	if flows, err = c.store.ListServiceFlows(c.ctx, time.Now().Add(-time.Hour)); err != nil || len(flows) != 1 {
		t.Fatalf("a flow from no address, or on no service segment, was kept: %+v %v", flows, err)
	}
	dns := LANFlow{Attempt: first.Attempt.ID, Direction: LANOut, Peer: "192.168.1.1", Port: 53, Packets: 4, Bytes: 300}
	for _, node := range []string{"a", "a", "b"} {
		if err := c.store.RecordFabricLinks(c.ctx, node, FabricLinksReport{Peers: []FabricPeerSeen{}, LANFlows: []LANFlow{dns, {Attempt: "att_none", Direction: LANIn, Peer: "192.168.1.9", Port: 22, Packets: 1}, {Attempt: first.Attempt.ID, Direction: "sideways", Peer: "192.168.1.1", Port: 1, Packets: 1}}}); err != nil {
			t.Fatal(err)
		}
	}
	lan, err := c.store.ListLANFlows(c.ctx, time.Now().Add(-time.Hour))
	if err != nil || len(lan) != 1 || lan[0].Packets != 8 || lan[0].Label != "p1/serve-p1" || lan[0].NodeID != "a" {
		t.Fatalf("LAN flows recorded (only what a reports of its own Attempts): %+v %v", lan, err)
	}
	if alerts, err = c.store.ControlAlerts(c.ctx); err != nil || !slices.ContainsFunc(alerts, func(a ControlAlert) bool {
		return a.Kind == AlertLANTraffic && strings.Contains(a.Message, "1 LAN peers") && strings.Contains(a.Message, "p1 -> 192.168.1.1:53")
	}) {
		t.Fatalf("alerts: %+v %v", alerts, err)
	}
	off, err := c.store.SyncFabric(c.ctx, "a", FabricPlan{Prefix: plan.Prefix, SegmentPrefix: plan.SegmentPrefix, ServicePolicy: ServicePolicyOff}, FabricSelf{PublicKey: fabricKey('a'), ListenPort: 51820, Routing: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, seg := range off.Segments {
		if seg.Policy != nil {
			t.Fatalf("a policy with service_policy off: %+v", seg.Policy)
		}
	}
	if err := c.store.RecordTerminal(c.ctx, first.Attempt.ID, first.Lease.ID, first.Lease.CoordinationEpoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	if got := sync("b", 1).Names; len(got) != 1 || got["chat.p1.kairo.local"] != nil {
		t.Fatalf("names once p1's attempt left running: %v", got)
	}
	if _, err := c.store.testExec(`INSERT INTO service_flows(vni,src,dst,port,node_id,src_label,dst_label,packets,bytes,first_seen,last_seen)
		SELECT $1,'10.210.9.'||(n%250),'10.210.8.'||(n/250),9000+n,'a','','',1000+n,1,$2,$2 FROM generate_series(1,1000) n`, flow.VNI, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if alerts, err = c.store.ControlAlerts(c.ctx); err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(alerts, func(a ControlAlert) bool { return a.Kind == AlertServicePolicy })
	if i < 0 || !strings.Contains(alerts[i].Message, "1001 flows") {
		t.Fatalf("the policy alert over 1001 flows: %+v", alerts)
	}
	if since, err := time.Parse(time.RFC3339Nano, alerts[i].Since); err != nil || !since.Equal(mustTime(t, earlier).Round(time.Microsecond)) {
		t.Fatalf("the policy alert since %s, not the first flow's %s (one of the fewest packets, past the first 1000): %v", alerts[i].Since, earlier, err)
	}
	if _, err := c.store.testExec(`UPDATE execution_requests SET ports_json='not json' WHERE id=$1`, second.Execution.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.SyncFabric(c.ctx, "b", plan, FabricSelf{PublicKey: fabricKey('b'), ListenPort: 51820, Routing: true}); err == nil || !strings.Contains(err.Error(), "the ports of the service") {
		t.Fatalf("a policy built over ports that cannot be read: %v", err)
	}
}

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return at
}
