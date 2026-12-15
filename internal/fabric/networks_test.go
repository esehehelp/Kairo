package fabric

import (
	"strings"
	"testing"

	"kairo/internal/store"
)

func TestAHostsOnlyNetworkReachesTheHost(t *testing.T) {
	rules := ingressRules("kf", "kairo0", "10.200.0.1", 4789, nil, []hostBridge{{name: "kfb10000"}, {name: "kfb10001", open: true}})
	if !strings.Contains(rules, `iifname "kfb10000" drop`) || strings.Contains(rules, `iifname "kfb10000" accept`) {
		t.Fatalf("the workload bridge is not closed to the host:\n%s", rules)
	}
	if !strings.Contains(rules, `iifname "kfb10001" accept`) || strings.Contains(rules, `iifname "kfb10001" drop`+"\n\t}") {
		t.Fatalf("the hosts-only bridge is not open to the host:\n%s", rules)
	}
	if !strings.Contains(rules, `iifname "kfb10001" oifname != "kfb10001" drop`) {
		t.Fatalf("the hosts-only bridge is routed elsewhere:\n%s", rules)
	}
	if suppressesARP(store.FabricSegment{Purpose: "network"}) || suppressesARP(store.FabricSegment{Purpose: "service"}) || !suppressesARP(store.FabricSegment{Purpose: "gang"}) {
		t.Fatal("ARP suppression by purpose")
	}
}

func TestFRRAdvertisesHostBridgesAndKeepsItsClusterIDWhateverTheOrder(t *testing.T) {
	view := func(reflectors ...string) store.FabricView {
		return store.FabricView{Address: "10.200.0.2", Prefix: "10.200.0.0/16", Routing: &store.FabricRouting{ASN: 4200000000, VXLANPort: 4789, Reflectors: reflectors, Reflector: true}}
	}
	ab := frrFiles("pve0", view("10.200.0.2", "10.200.0.1"))["frr.conf"]
	ba := frrFiles("pve0", view("10.200.0.1", "10.200.0.2"))["frr.conf"]
	if ab != ba {
		t.Fatalf("the reflectors' order changed the configuration:\n%s\n---\n%s", ab, ba)
	}
	if !strings.Contains(ab, " bgp cluster-id 10.200.0.1\n") || !strings.Contains(ab, "  advertise-svi-ip\n") {
		t.Fatalf("frr.conf:\n%s", ab)
	}
}
