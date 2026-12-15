package fabric

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"kairo/internal/store"
)

type lanCounter interface {
	servicePolicer
	attemptLANPorts(ctx context.Context, prefix, names string) (map[string]string, error)
	takeSet(ctx context.Context, table, set string) ([]byte, error)
}

const lanPrivate = "10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 169.254.0.0/16"

func lanCountTable(names string) string { return names + "lan" }

func lanCountRules(table string, ports []string) string {
	quoted := make([]string, len(ports))
	for i, p := range ports {
		quoted[i] = fmt.Sprintf("%q", p)
	}
	return fmt.Sprintf(`table bridge %[1]s {}
delete table bridge %[1]s
table bridge %[1]s {
	set ports { type ifname; elements = { %[2]s }; }
	set out { type ifname . ipv4_addr . inet_service; size 65536; flags dynamic,timeout; timeout 10m; }
	set in { type ifname . ipv4_addr . inet_service; size 65536; flags dynamic,timeout; timeout 10m; }
	chain prerouting {
		type filter hook prerouting priority -5; policy accept;
		meta iifname != @ports accept
		ether type != ip accept
		ip daddr != { %[3]s } accept
		ip frag-off & 0x1fff != 0 accept
		tcp flags & (syn | ack) == syn update @out { meta iifname . ip daddr . tcp dport counter }
		meta l4proto udp update @out { meta iifname . ip daddr . udp dport counter }
		meta l4proto icmp update @out { meta iifname . ip daddr . 0 counter }
	}
	chain postrouting {
		type filter hook postrouting priority -5; policy accept;
		meta oifname != @ports accept
		ether type != ip accept
		ip saddr != { %[3]s } accept
		ip frag-off & 0x1fff != 0 accept
		tcp flags & (syn | ack) == syn update @in { meta oifname . ip saddr . tcp dport counter }
		udp dport < 32768 update @in { meta oifname . ip saddr . udp dport counter }
	}
}
`, table, strings.Join(quoted, ", "), lanPrivate)
}

func parseLANFlows(direction string, ports map[string]string, body []byte) ([]store.LANFlow, error) {
	counts, err := setCounts(body)
	if err != nil {
		return nil, err
	}
	var out []store.LANFlow
	for _, c := range counts {
		var port, peer string
		var number int
		if len(c.concat) != 3 || jsonInto(c.concat[0], &port) != nil || jsonInto(c.concat[1], &peer) != nil || jsonInto(c.concat[2], &number) != nil {
			continue
		}
		attempt, ok := ports[port]
		if !ok {
			continue
		}
		out = append(out, store.LANFlow{Attempt: attempt, Direction: direction, Peer: peer, Port: number, Packets: c.packets, Bytes: c.bytes})
	}
	return out, nil
}

func mergeLANFlows(flows []store.LANFlow) []store.LANFlow {
	type key struct {
		attempt, direction, peer string
		port                     int
	}
	at := map[key]int{}
	var out []store.LANFlow
	for _, f := range flows {
		k := key{f.Attempt, f.Direction, f.Peer, f.Port}
		if i, ok := at[k]; ok {
			out[i].Packets += f.Packets
			out[i].Bytes += f.Bytes
			continue
		}
		at[k] = len(out)
		out = append(out, f)
	}
	if len(out) > serviceFlowsSent {
		slices.SortStableFunc(out, func(a, b store.LANFlow) int { return int(min(max(b.Packets-a.Packets, -1), 1)) })
		out = out[:serviceFlowsSent]
	}
	return out
}

func (m *Manager) lanFlows(ctx context.Context, l link) []store.LANFlow {
	c, ok := l.(lanCounter)
	if ok && m.AttemptPrefix != "" {
		m.countLAN(ctx, c)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]store.LANFlow(nil), m.lanPending...)
}

func (m *Manager) countLAN(ctx context.Context, c lanCounter) {
	names := m.names()
	table := lanCountTable(names)
	ports, err := c.attemptLANPorts(ctx, m.AttemptPrefix, names)
	if err != nil {
		if !m.lanFailed {
			m.logger().Warn("Attempts' traffic to the LAN not counted", "error", err)
		}
		m.lanFailed = true
		return
	}
	m.lanFailed = false
	known := maps.Clone(m.lanPorts)
	if known == nil {
		known = map[string]string{}
	}
	maps.Copy(known, ports)
	var taken []store.LANFlow
	for _, direction := range []string{store.LANOut, store.LANIn} {
		body, err := c.takeSet(ctx, table, direction)
		if err != nil {
			continue
		}
		flows, err := parseLANFlows(direction, known, body)
		if err == nil {
			taken = append(taken, flows...)
		}
	}
	m.mu.Lock()
	m.lanPending = mergeLANFlows(append(m.lanPending, taken...))
	m.mu.Unlock()
	if len(ports) == 0 {
		if m.lanApplied != "" || m.lanPorts == nil {
			if err := c.removeServicePolicy(ctx, table); err == nil {
				m.lanApplied = ""
			}
		}
		m.lanPorts = ports
		return
	}
	rules := lanCountRules(table, slices.Sorted(maps.Keys(ports)))
	if rules != m.lanApplied {
		if err := c.applyServicePolicy(ctx, table, rules); err != nil {
			m.logger().Warn("Attempts' traffic to the LAN not counted", "error", err)
			return
		}
		m.lanApplied = rules
	}
	m.lanPorts = ports
}

func lanPortsOf(body []byte, prefix, names string) (map[string]string, error) {
	var instances []struct {
		Name    string                       `json:"name"`
		Config  map[string]string            `json:"config"`
		Devices map[string]map[string]string `json:"expanded_devices"`
	}
	if err := jsonInto(body, &instances); err != nil {
		return nil, err
	}
	ports := map[string]string{}
	for _, in := range instances {
		rest, ok := strings.CutPrefix(in.Name, prefix)
		if !ok || rest == "" {
			continue
		}
		for name, d := range in.Devices {
			if d["type"] != "nic" || d["nictype"] != "bridged" || strings.HasPrefix(d["parent"], names) {
				continue
			}
			if veth := in.Config["volatile."+name+".host_name"]; veth != "" {
				ports[veth] = "att_" + rest
			}
		}
	}
	return ports, nil
}
