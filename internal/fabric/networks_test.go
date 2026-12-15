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
