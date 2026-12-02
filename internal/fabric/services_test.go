package fabric

import (
	"strings"
	"testing"
)

func TestTheHostTakesOnlyRepliesFromTheServiceSegment(t *testing.T) {
	rules := ingressRules("kf", "kairo0", "10.209.0.1", 4789, nil, []string{"kfb10000"})
	for _, want := range []string{
		"iifname \"kfb10000\" ct state established,related accept\n\t\tiifname \"kfb10000\" drop\n\t}",
		"\t\tiifname \"kfb10000\" oifname != \"kfb10000\" drop\n\t\toifname \"kfb10000\" iifname != \"kfb10000\" drop\n\t\tiifname \"kairo0\" ct state established,related accept",
	} {
		if !strings.Contains(rules, want) {
			t.Fatalf("rules lack %q:\n%s", want, rules)
		}
	}
	if strings.Contains(ingressRules("kf", "kairo0", "10.209.0.1", 4789, nil, nil), "kfb") {
		t.Fatal("rules for a segment the host is not on")
	}
}
