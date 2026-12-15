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
	guardErr error
	hosted   []int
	guarded  [][]hostBridge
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
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link, Routing: true, NodeID: "d", RouterName: "kairo-frr", HostPorts: []int{7474},
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil }}
	_ = m.Once(context.Background())
	if len(link.hosted) != 1 || link.hosted[0] != 10001 {
		t.Fatalf("host addresses set while the guard failed: %v (only the hosts-only network may get one)", link.hosted)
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
	if workload == nil || len(workload.allow) != 1 || workload.allow[0] != 7474 || workload.open {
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
}

func TestTheAPIPortIsTheOnlyWayFromTheWorkloadBridgeToTheHost(t *testing.T) {
	rules := ingressRules("kf", "kairo0", "10.200.0.4", 4789, nil, []hostBridge{{name: "kfb10000", allow: []int{7474}}, {name: "kfb10001", open: true}})
	accept := strings.Index(rules, `iifname "kfb10000" tcp dport 7474 accept`)
	drop := strings.Index(rules, `iifname "kfb10000" drop`)
	if accept < 0 || drop < 0 || accept > drop {
		t.Fatalf("the workload bridge does not accept the API port before dropping the rest:\n%s", rules)
	}
	if strings.Contains(rules, `iifname "kfb10001" tcp dport`) {
		t.Fatalf("an API rule on a bridge that allows nothing:\n%s", rules)
	}
}
