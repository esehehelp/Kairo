package fabric

import (
	"context"
	"errors"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

type guardedLink struct {
	*fakeLink
	listErr  error
	guardErr error
	hosted   []int
	unhosted []int
	downed   []int
	guarded  [][]hostBridge
}

func (g *guardedLink) segments(ctx context.Context, names string) ([]int, error) {
	if g.listErr != nil {
		return nil, g.listErr
	}
	return g.fakeLink.segments(ctx, names)
}

func (g *guardedLink) hostOffSegment(_ context.Context, _ string, vni int, down bool) error {
	g.unhosted = append(g.unhosted, vni)
	if down {
		g.downed = append(g.downed, vni)
	}
	return nil
}

func (g *guardedLink) hostOnSegment(_ context.Context, _ string, seg store.FabricSegment) error {
	g.hosted = append(g.hosted, seg.VNI)
	return nil
}

func (g *guardedLink) guardIngress(_ context.Context, _, _, _ string, _ int, _ []netip.AddrPort, hostBridges []hostBridge) error {
	g.guarded = append(g.guarded, hostBridges)
	return g.guardErr
}

func TestNoWorkloadHostAddressGoesUpWithoutTheGuard(t *testing.T) {
	link := &guardedLink{fakeLink: &fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}, guardErr: errors.New("nft refused")}
	view := store.FabricView{Address: "10.66.0.4", Prefix: "10.66.0.0/16", Peers: []store.FabricNode{}, Routing: &store.FabricRouting{ASN: 4200000000, VXLANPort: 4790},
		Segments: []store.FabricSegment{
			{VNI: 10000, Subnet: "10.67.0.0/24", MTU: 1370, Purpose: "service", HostAddress: "10.67.0.5/24"},
			{VNI: 10001, Subnet: "10.67.1.0/24", MTU: 1370, Purpose: "network", Name: store.ManagementNetwork, HostsOnly: true, HostAddress: "10.67.1.1/24"},
		}}
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link, Routing: true, NodeID: "d", RouterName: "kairo-frr", Daemon: true, HostPorts: []int{7474},
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil }}
	_ = m.Once(context.Background())
	if len(link.hosted) != 1 || link.hosted[0] != 10001 {
		t.Fatalf("host addresses set while the guard failed: %v (only the hosts-only network may get one)", link.hosted)
	}
	if len(link.unhosted) != 1 || link.unhosted[0] != 10000 {
		t.Fatalf("the workload host address was not taken off while unguarded: %v", link.unhosted)
	}
	if m.APIReady("10.67.0.5") {
		t.Fatal("the API is ready while the guard failed")
	}
	if len(link.downed) != 1 || link.downed[0] != 10000 {
		t.Fatalf("the daemon's workload bridge stayed up while unguarded: %v", link.downed)
	}
	if _, up := link.segs[10000]; up {
		t.Fatal("the daemon's workload segment was brought up again while unguarded")
	}
	if _, err := m.EnsureSegment(context.Background(), store.FabricSegment{VNI: 100001, Subnet: "10.67.9.0/24", MTU: 1370, Purpose: "gang"}); err == nil {
		t.Fatal("a launch-time segment was made on the daemon's node")
	}
	if len(link.guarded) == 0 {
		t.Fatal("no guard attempted before the host addresses")
	}
	first := link.guarded[0]
	var workload *hostBridge
	for i := range first {
		if first[i].name == "kfb10000" {
			workload = &first[i]
		}
	}
	if workload == nil || len(workload.allow) != 1 || workload.allow[0] != 7474 || workload.open || workload.addr.String() != "10.67.0.5" || workload.names.IsValid() {
		t.Fatalf("the guard before host addresses did not close the workload bridge to all but the API port: %+v", first)
	}
	link.guardErr = nil
	link.hosted = nil
	if err := m.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(link.hosted) != 2 {
		t.Fatalf("host addresses not set once the guard is in place: %v", link.hosted)
	}
	if !m.APIReady("10.67.0.5") || m.APIReady("10.67.1.1") {
		t.Fatal("the API is not ready on the daemon's workload address once guarded, or ready elsewhere")
	}
	link.guardErr = errors.New("nft gone")
	link.unhosted = nil
	_ = m.Once(context.Background())
	if m.APIReady("10.67.0.5") || len(link.unhosted) != 1 {
		t.Fatalf("a guard lost after success left the API ready or the address on: ready=%v off=%v", m.APIReady("10.67.0.5"), link.unhosted)
	}
}

func TestTheAPIPortIsTheOnlyWayFromTheWorkloadBridgeToTheHost(t *testing.T) {
	rules := ingressRules("kf", "kairo0", "10.200.0.4", 4789, nil, []hostBridge{{name: "kfb10000", allow: []int{7474}, addr: netip.MustParseAddr("10.201.0.3")}, {name: "kfb10001", open: true}, {name: "kfb10002", allow: []int{7474}}})
	accept := strings.Index(rules, `iifname "kfb10000" ip daddr 10.201.0.3 tcp dport 7474 accept`)
	drop := strings.Index(rules, `iifname "kfb10000" drop`)
	if accept < 0 || drop < 0 || accept > drop {
		t.Fatalf("the workload bridge does not accept the API port before dropping the rest:\n%s", rules)
	}
	if strings.Contains(rules, `iifname "kfb10001" ip daddr`) || strings.Contains(rules, `iifname "kfb10002" ip daddr`) {
		t.Fatalf("an API rule on a bridge that allows nothing, or without an address:\n%s", rules)
	}
	if !strings.Contains(rules, `iifname "kfb10000" ct state established,related ct direction reply accept`) {
		t.Fatalf("established traffic is not limited to replies:\n%s", rules)
	}
}

func TestAWorkloadSegmentOnceHostedIsTakenDownWhenTheNodeCannotListItsSegments(t *testing.T) {
	link := &guardedLink{fakeLink: &fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}}
	view := store.FabricView{Address: "10.66.0.4", Prefix: "10.66.0.0/16", Peers: []store.FabricNode{}, Routing: &store.FabricRouting{ASN: 4200000000, VXLANPort: 4790},
		Segments: []store.FabricSegment{{VNI: 10000, Subnet: "10.67.0.0/24", MTU: 1370, Purpose: "service", HostAddress: "10.67.0.5/24"}}}
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link, Routing: true, NodeID: "d", RouterName: "kairo-frr", Daemon: true, HostPorts: []int{7474},
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil }}
	_ = m.Once(context.Background())
	if len(link.hosted) != 1 || !m.APIReady("10.67.0.5") {
		t.Fatalf("setup: hosted %v ready %v", link.hosted, m.APIReady("10.67.0.5"))
	}
	view.Segments = nil
	link.listErr = errors.New("ip link failed")
	link.unhosted, link.downed = nil, nil
	_ = m.Once(context.Background())
	if len(link.downed) != 1 || link.downed[0] != 10000 {
		t.Fatalf("a workload segment hosted before was not taken down when the segments could not be listed: %v", link.downed)
	}
	if m.APIReady("10.67.0.5") {
		t.Fatal("the API is still ready")
	}
}

func TestAWithdrawnHostAddressStaysGuardedUntilItIsTakenOff(t *testing.T) {
	link := &guardedLink{fakeLink: &fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}}
	seg := store.FabricSegment{VNI: 10000, Subnet: "10.67.0.0/24", MTU: 1370, Purpose: "service", HostAddress: "10.67.0.5/24"}
	view := store.FabricView{Address: "10.66.0.4", Prefix: "10.66.0.0/16", Peers: []store.FabricNode{}, Routing: &store.FabricRouting{ASN: 4200000000, VXLANPort: 4790}, Segments: []store.FabricSegment{seg}}
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link, Routing: true, NodeID: "d", RouterName: "kairo-frr", Daemon: true, HostPorts: []int{7474},
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil }}
	_ = m.Once(context.Background())
	seg.HostAddress = ""
	view.Segments = []store.FabricSegment{seg}
	link.guarded, link.unhosted = nil, nil
	_ = m.Once(context.Background())
	for i, rules := range link.guarded {
		closed := false
		for _, hb := range rules {
			if hb.name == "kfb10000" && !hb.open && len(hb.allow) == 0 {
				closed = true
			}
		}
		if !closed {
			t.Fatalf("guard install %d left the withdrawn bridge out: %+v", i, rules)
		}
	}
	if len(link.unhosted) != 1 || link.unhosted[0] != 10000 {
		t.Fatalf("the withdrawn host address was not taken off: %v", link.unhosted)
	}
	if m.APIReady("10.67.0.5") {
		t.Fatal("the API is ready on a withdrawn address")
	}
}

func TestTheDaemonKeepsEveryWorkloadBridgeGuardedWhateverItsHistory(t *testing.T) {
	link := &guardedLink{fakeLink: &fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}}
	seg := store.FabricSegment{VNI: 10000, Subnet: "10.67.0.0/24", MTU: 1370, Purpose: "service"}
	view := store.FabricView{Address: "10.66.0.4", Prefix: "10.66.0.0/16", Peers: []store.FabricNode{}, Routing: &store.FabricRouting{ASN: 4200000000, VXLANPort: 4790}, Segments: []store.FabricSegment{seg}}
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link, Routing: true, NodeID: "d", RouterName: "kairo-frr", Daemon: true, HostPorts: []int{7474},
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil }}
	for round := 0; round < 2; round++ {
		link.guarded = nil
		_ = m.Once(context.Background())
		for i, rules := range link.guarded {
			closed := false
			for _, hb := range rules {
				if hb.name == "kfb10000" && !hb.open && len(hb.allow) == 0 {
					closed = true
				}
			}
			if !closed {
				t.Fatalf("round %d, guard install %d: an addressless workload bridge on a daemon that never hosted it is not guarded: %+v", round, i, rules)
			}
		}
	}
	link.guardErr = errors.New("nft gone")
	link.downed = nil
	_ = m.Once(context.Background())
	if len(link.downed) == 0 || link.downed[0] != 10000 {
		t.Fatalf("an addressless workload bridge stayed up on an unguarded daemon: %v", link.downed)
	}
}
