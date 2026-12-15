package fabric

import (
	"net/netip"
	"strings"
	"testing"
)

func TestTheHostTakesOnlyRepliesAndQueriesForNamesFromTheServiceSegment(t *testing.T) {
	rules := ingressRules("kf", "kairo0", "10.209.0.1", 4789, nil, []hostBridge{{name: "kfb10000", names: netip.MustParseAddr("10.210.0.1")}, {name: "kfb10001"}})
	for _, want := range []string{
		"iifname \"kfb10000\" ct state established,related ct direction reply accept\n\t\tiifname \"kfb10000\" ip daddr 10.210.0.1 udp dport 53 accept\n\t\tiifname \"kfb10000\" ip daddr 10.210.0.1 tcp dport 53 accept\n" +
			"\t\tiifname \"kfb10000\" ip daddr 224.0.0.251 udp dport 5353 accept\n\t\tiifname \"kfb10000\" drop\n",
		"iifname \"kfb10001\" ct state established,related ct direction reply accept\n\t\tiifname \"kfb10001\" drop\n\t}",
		"\t\tiifname \"kfb10000\" oifname != \"kfb10000\" drop\n\t\toifname \"kfb10000\" iifname != \"kfb10000\" drop\n\t\tiifname \"kfb10001\" oifname != \"kfb10001\" drop\n\t\toifname \"kfb10001\" iifname != \"kfb10001\" drop\n\t\tiifname \"kairo0\" ct state established,related accept",
	} {
		if !strings.Contains(rules, want) {
			t.Fatalf("rules lack %q:\n%s", want, rules)
		}
	}
	if strings.Contains(ingressRules("kf", "kairo0", "10.209.0.1", 4789, nil, nil), "kfb") {
		t.Fatal("rules for a segment the host is not on")
	}
}
