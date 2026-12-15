package fabric

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

type lanLink struct {
	*policyLink
	ports map[string]string
	sets  map[string]string
}

func (l *lanLink) attemptLANPorts(context.Context, string, string) (map[string]string, error) {
	return l.ports, nil
}

func (l *lanLink) takeSet(_ context.Context, _, set string) ([]byte, error) {
	body := l.sets[set]
	delete(l.sets, set)
	if body == "" {
		body = `{"nftables":[]}`
	}
	return []byte(body), nil
}

const lanInstances = `[{"name":"kairo-att-1f30","config":{"volatile.eth0.host_name":"veth7fde3867","volatile.kairo-service.host_name":"veth54019b1b"},
"expanded_devices":{"eth0":{"type":"nic","nictype":"bridged","parent":"vmbr0","name":"eth0"},"kairo-service":{"type":"nic","nictype":"bridged","parent":"kfb10000","name":"svc0"},"root":{"type":"disk","path":"/"}}},
{"name":"kairo-frr","config":{"volatile.eth0.host_name":"veth00000001"},"expanded_devices":{"eth0":{"type":"nic","nictype":"bridged","parent":"vmbr0"}}}]`

func TestOnlyAnAttemptsNICOnTheLANBridgeIsCounted(t *testing.T) {
	ports, err := lanPortsOf([]byte(lanInstances), "kairo-att-", "kf")
	if err != nil || len(ports) != 1 || ports["veth7fde3867"] != "att_1f30" {
		t.Fatalf("ports %v %v", ports, err)
	}
	rules := lanCountRules("kflan", []string{"veth7fde3867"})
	if !strings.Contains(rules, `elements = { "veth7fde3867" }`) || strings.Contains(rules, "drop") || !strings.Contains(rules, "tcp flags & (syn | ack) == syn update @out") {
		t.Fatalf("rules:\n%s", rules)
	}
}

func TestANodeReportsItsAttemptsTrafficToTheLANUntilItIsSent(t *testing.T) {
	view := store.FabricView{Address: "10.66.0.4", Prefix: "10.66.0.0/16", Peers: []store.FabricNode{}, Routing: &store.FabricRouting{ASN: 4200000000, VXLANPort: 4790}}
	link := &lanLink{policyLink: &policyLink{fakeLink: &fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}, flows: `{"nftables":[]}`},
		ports: map[string]string{"veth7fde3867": "att_1f30"}, sets: map[string]string{}}
	var reports []store.FabricLinksReport
	failing := false
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link, Routing: true, NodeID: "w", RouterName: "kairo-frr", AttemptPrefix: "kairo-att-",
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil },
		Report: func(_ context.Context, r store.FabricLinksReport) error {
			if failing {
				return context.DeadlineExceeded
			}
			reports = append(reports, r)
			return nil
		}}
	ctx := context.Background()
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.report(ctx); err != nil {
		t.Fatal(err)
	}
	if len(link.applied) != 1 || !strings.Contains(link.applied[0], "veth7fde3867") {
		t.Fatalf("applied %v", link.applied)
	}
	link.sets["out"] = `{"nftables":[{"set":{"name":"out","elem":[{"elem":{"val":{"concat":["veth7fde3867","192.168.1.1",53]},"counter":{"packets":4,"bytes":300}}},
{"elem":{"val":{"concat":["veth99999999","192.168.1.1",53]},"counter":{"packets":9,"bytes":900}}}]}}]}`
	link.ports = map[string]string{}
	failing = true
	if err := m.report(ctx); err == nil {
		t.Fatal("a failed report was taken for sent")
	}
	failing = false
	if err := m.report(ctx); err != nil {
		t.Fatal(err)
	}
	last := reports[len(reports)-1].LANFlows
	if len(last) != 1 || last[0] != (store.LANFlow{Attempt: "att_1f30", Direction: store.LANOut, Peer: "192.168.1.1", Port: 53, Packets: 4, Bytes: 300}) {
		t.Fatalf("the flows of an Attempt that has gone, counted while it ran: %+v", last)
	}
	if len(link.removed) != 1 || len(link.applied) != 1 {
		t.Fatalf("the table once no Attempt is on the LAN: applied %d, removed %v", len(link.applied), link.removed)
	}
	if err := m.report(ctx); err != nil || len(reports[len(reports)-1].LANFlows) != 0 {
		t.Fatalf("flows sent twice: %+v %v", reports[len(reports)-1], err)
	}
}
