package fabric

import (
	"context"
	"errors"
	"log/slog"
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
	taken   int
	takeErr error
}

func (p *policyLink) applyServicePolicy(_ context.Context, _, rules string) error {
	p.applied = append(p.applied, rules)
	return nil
}

func (p *policyLink) removeServicePolicy(_ context.Context, table string) error {
	p.removed = append(p.removed, table)
	return nil
}

func (p *policyLink) takeServiceFlows(context.Context, string) ([]byte, error) {
	if p.takeErr != nil {
		return nil, p.takeErr
	}
	body := p.flows
	p.flows = `{"nftables":[]}`
	p.taken++
	return []byte(body), nil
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
	if strings.Contains(rules, "\t\tdrop\n") || !strings.Contains(rules, "ether type arp accept") || !strings.Contains(rules, "ether type ip6 accept") || !strings.Contains(rules, "ip frag-off & 0x1fff != 0 accept") {
		t.Fatalf("a policy that counts:\n%s", rules)
	}
	p.Mode, p.Pairs, p.Ports = store.ServicePolicyDrop, nil, nil
	rules = servicePolicyRules("kfsvc10000", "kfb10000", p)
	if !strings.Contains(rules, "\t\tdrop\n") || !strings.Contains(rules, "ether type ip6 drop") || !strings.Contains(rules, "set pairs { type ipv4_addr . ipv4_addr; }") {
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
	failing := false
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link, Routing: true, NodeID: "w", RouterName: "kairo-frr",
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil },
		Report: func(_ context.Context, r store.FabricLinksReport) error {
			if failing {
				return context.DeadlineExceeded
			}
			reports = append(reports, r)
			return nil
		}}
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
	failing = true
	if err := m.report(ctx); err == nil {
		t.Fatal("a failed report was taken for sent")
	}
	failing = false
	if err := m.report(ctx); err != nil {
		t.Fatal(err)
	}
	table := servicePolicyTable(m.names(), 10000)
	if len(reports) != 1 || len(reports[0].ServiceFlows) != 1 || reports[0].ServiceFlows[0].Packets != 5 {
		t.Fatalf("the flows of a failed report, sent with the next: %+v", reports)
	}
	if err := m.report(ctx); err != nil || len(reports) != 2 || len(reports[1].ServiceFlows) != 0 {
		t.Fatalf("flows sent twice: %+v %v", reports, err)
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
	if len(reports) != 3 || len(reports[2].ServiceFlows) != 1 {
		t.Fatalf("the flows counted before the policy changed were lost: %+v", reports)
	}
	view.Segments[0].Policy = nil
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if len(link.removed) != 1 || link.removed[0] != table {
		t.Fatalf("a policy turned off was not taken down: %v", link.removed)
	}
	restarted := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: m.KeyFile, link: link, Routing: true, NodeID: "w", RouterName: "kairo-frr",
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil }}
	if err := restarted.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if len(link.removed) != 2 {
		t.Fatalf("a table a former agent left is taken down only by the agent that put it up: %v", link.removed)
	}
}

func TestACountsReadCutShortByAShutdownIsNotBlamedOnTheKernel(t *testing.T) {
	var logs strings.Builder
	m := &Manager{Logger: slog.New(slog.NewTextHandler(&logs, nil))}
	stopped, stop := context.WithCancel(context.Background())
	stop()
	m.keepFlows(stopped, &policyLink{takeErr: errors.New("nft -j reset set bridge kfsvc10000 seen: context canceled: ")}, "kfsvc10000", 10000)
	if logs.Len() != 0 || m.takeFailed["kfsvc10000"] {
		t.Fatalf("a read cut short by stopping was reported: %q, failed %v", logs.String(), m.takeFailed)
	}
	m.keepFlows(context.Background(), &policyLink{takeErr: errors.New("nft -j reset set bridge kfsvc10000 seen: exit status 1: Error: syntax error, unexpected reset")}, "kfsvc10000", 10000)
	if !strings.Contains(logs.String(), "needs Linux 6.5 or later") {
		t.Fatalf("an nft without reset was not named: %q", logs.String())
	}
	logs.Reset()
	m.keepFlows(context.Background(), &policyLink{takeErr: errors.New("nft -j reset set bridge kfsvc10001 seen: exit status 1: Error: Could not process rule: Device or resource busy")}, "kfsvc10001", 10001)
	if !strings.Contains(logs.String(), "counts not read") || strings.Contains(logs.String(), "Linux 6.5") {
		t.Fatalf("another failure was blamed on the kernel: %q", logs.String())
	}
}

func TestFlowsAreMergedAndCappedByPackets(t *testing.T) {
	var flows []store.ServiceFlow
	for i := range serviceFlowsSent + 10 {
		flows = append(flows, store.ServiceFlow{VNI: 1, Src: "10.0.0.1", Dst: "10.0.0.2", Port: i + 1, Packets: int64(i + 1)})
	}
	flows = append(flows, store.ServiceFlow{VNI: 1, Src: "10.0.0.1", Dst: "10.0.0.2", Port: 1, Packets: 100000})
	got := mergeFlows(flows)
	if len(got) != serviceFlowsSent || got[0].Port != 1 || got[0].Packets != 100001 {
		t.Fatalf("merged %d flows, the first %+v", len(got), got[0])
	}
}
