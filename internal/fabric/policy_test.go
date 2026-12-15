package fabric

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

type policyLink struct {
	*fakeLink
	applied []string
	removed []string
	flows   string
	flushed []string
}

func (p *policyLink) applyServicePolicy(_ context.Context, _, rules string) error {
	p.applied = append(p.applied, rules)
	return nil
}

func (p *policyLink) removeServicePolicy(_ context.Context, table string) error {
	p.removed = append(p.removed, table)
	return nil
}

func (p *policyLink) readServiceFlows(context.Context, string) ([]byte, error) {
	return []byte(p.flows), nil
}

func (p *policyLink) flushServiceFlows(_ context.Context, table string) error {
	p.flushed = append(p.flushed, table)
	p.flows = `{"nftables":[]}`
	return nil
}

const seenFlows = `{"nftables":[{"metainfo":{"version":"1.0.6"}},{"set":{"family":"bridge","name":"seen","table":"x","type":["ipv4_addr","ipv4_addr","inet_service"],
"elem":[{"elem":{"val":{"concat":["10.210.0.4","10.210.0.3",8000]},"timeout":604800,"expires":604000,"counter":{"packets":5,"bytes":300}}},
{"elem":{"val":{"concat":["10.210.0.9","10.210.0.3",22]},"counter":{"packets":0,"bytes":0}}}]}}]}`

func TestTheServicePolicyIsWrittenAsBridgeRulesThatCountOrDrop(t *testing.T) {
	p := store.ServicePolicy{Mode: store.ServicePolicyCount, Local: []string{"10.210.0.3"}, Hosts: []string{"10.210.0.1"},
		Pairs: []store.PolicyPair{{Src: "10.210.0.4", Dst: "10.210.0.3"}}, Ports: []store.PolicyPort{{Src: "10.210.0.8", Dst: "10.210.0.3", Port: 8080}}}
	rules := servicePolicyRules("kfsvc10000", "kfb10000", p)
	for _, want := range []string{"table bridge kfsvc10000 {\n", `meta ibrname != "kfb10000" accept`, "elements = { 10.210.0.4 . 10.210.0.3 }",
		"elements = { 10.210.0.8 . 10.210.0.3 . 8080 }", "ip daddr != @local accept", "update @seen { ip saddr . ip daddr . th dport counter }"} {
		if !strings.Contains(rules, want) {
			t.Fatalf("rules lack %q:\n%s", want, rules)
		}
	}
	if strings.Contains(rules, "\t\tdrop\n") {
		t.Fatalf("a policy that counts drops:\n%s", rules)
	}
	p.Mode, p.Pairs, p.Ports = store.ServicePolicyDrop, nil, nil
	rules = servicePolicyRules("kfsvc10000", "kfb10000", p)
	if !strings.Contains(rules, "\t\tdrop\n") || !strings.Contains(rules, "set pairs { type ipv4_addr . ipv4_addr; }") {
		t.Fatalf("a policy that drops, with no pairs:\n%s", rules)
	}
	flows, err := parseServiceFlows(10000, []byte(seenFlows))
	if err != nil || len(flows) != 1 || flows[0] != (store.ServiceFlow{VNI: 10000, Src: "10.210.0.4", Dst: "10.210.0.3", Port: 8000, Packets: 5, Bytes: 300}) {
		t.Fatalf("flows read %+v %v", flows, err)
	}
}

func TestANodeKeepsItsServicePolicyAndReportsWhatItWouldDrop(t *testing.T) {
	policy := &store.ServicePolicy{Mode: store.ServicePolicyCount, Local: []string{"10.210.0.3"}}
	view := store.FabricView{Address: "10.66.0.4", Prefix: "10.66.0.0/16", Peers: []store.FabricNode{},
		Routing:  &store.FabricRouting{ASN: 4200000000, VXLANPort: 4790},
		Segments: []store.FabricSegment{{VNI: 10000, Subnet: "10.210.0.0/24", MTU: 1370, Purpose: "service", Policy: policy}}}
	link := &policyLink{fakeLink: &fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}, flows: `{"nftables":[]}`}
	var reports []store.FabricLinksReport
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link, Routing: true, NodeID: "w", RouterName: "kairo-frr",
		Sync:   func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil },
		Report: func(_ context.Context, r store.FabricLinksReport) error { reports = append(reports, r); return nil }}
	ctx := context.Background()
	for range 2 {
		if err := m.Once(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if len(link.applied) != 1 {
		t.Fatalf("the policy applied %d times for one unchanged policy", len(link.applied))
	}
	link.flows = seenFlows
	if err := m.report(ctx); err != nil {
		t.Fatal(err)
	}
	table := servicePolicyTable(m.names(), 10000)
	if len(reports) != 1 || len(reports[0].ServiceFlows) != 1 || reports[0].ServiceFlows[0].Packets != 5 || len(link.flushed) != 1 || link.flushed[0] != table {
		t.Fatalf("report %+v, flushed %v", reports, link.flushed)
	}
	link.flows = seenFlows
	policy.Pairs = []store.PolicyPair{{Src: "10.210.0.4", Dst: "10.210.0.3"}}
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if len(link.applied) != 2 {
		t.Fatalf("a changed policy applied %d times in all", len(link.applied))
	}
	link.flows = `{"nftables":[]}`
	if err := m.report(ctx); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 2 || len(reports[1].ServiceFlows) != 1 {
		t.Fatalf("the flows counted before the policy changed were lost: %+v", reports[1])
	}
	view.Segments[0].Policy = nil
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if len(link.removed) != 1 || link.removed[0] != table {
		t.Fatalf("a policy turned off was not taken down: %v", link.removed)
	}
}
