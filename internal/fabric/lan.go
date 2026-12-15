package fabric

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"kairo/internal/store"
)

type lanCounter interface {
	servicePolicer
	attemptLANPorts(ctx context.Context, prefix, names string) (ports map[string]string, bridges []string, err error)
	takeSet(ctx context.Context, table, set string) ([]byte, error)
}

const (
	lanPrivate4 = "10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 169.254.0.0/16, 100.64.0.0/10"
	lanPrivate6 = "fe80::/10, fc00::/7"
	lanWait     = 10 * time.Second
)

var lanSets = []string{"out", "in", "out6", "in6"}

func lanCountTable(names string) string { return names + "lan" }

func fabricBridge(names, parent string) bool {
	rest, ok := strings.CutPrefix(parent, names+"b")
	if !ok || rest == "" {
		return false
	}
	_, err := strconv.Atoi(rest)
	return err == nil
}

func lanCountRules(table string, bridges []string) string {
	quoted := make([]string, len(bridges))
	for i, b := range bridges {
		quoted[i] = fmt.Sprintf("%q", b)
	}
	return fmt.Sprintf(`table bridge %[1]s {}
delete table bridge %[1]s
table bridge %[1]s {
	set out { type ifname . ipv4_addr . inet_service; size 65536; flags dynamic,timeout; timeout 10m; }
	set in { type ifname . ipv4_addr . inet_service; size 65536; flags dynamic,timeout; timeout 10m; }
	set out6 { type ifname . ipv6_addr . inet_service; size 65536; flags dynamic,timeout; timeout 10m; }
	set in6 { type ifname . ipv6_addr . inet_service; size 65536; flags dynamic,timeout; timeout 10m; }
	chain prerouting {
		type filter hook prerouting priority -5; policy accept;
		meta ibrname != { %[2]s } accept
		meta iifname != "veth*" accept
		ether daddr & 01:00:00:00:00:00 != 00:00:00:00:00:00 accept
		ether type ip jump out4
		ether type ip6 jump out6
	}
	chain out4 {
		ip daddr != { %[3]s } return
		ip frag-off & 0x1fff != 0 return
		tcp flags & (syn | ack) == syn update @out { meta iifname . ip daddr . tcp dport counter }
		udp dport < 32768 update @out { meta iifname . ip daddr . udp dport counter }
		icmp type echo-request update @out { meta iifname . ip daddr . 0 counter }
	}
	chain out6 {
		ip6 daddr != { %[4]s } return
		tcp flags & (syn | ack) == syn update @out6 { meta iifname . ip6 daddr . tcp dport counter }
		udp dport < 32768 update @out6 { meta iifname . ip6 daddr . udp dport counter }
		icmpv6 type echo-request update @out6 { meta iifname . ip6 daddr . 0 counter }
	}
	chain postrouting {
		type filter hook postrouting priority -5; policy accept;
		meta obrname != { %[2]s } accept
		meta oifname != "veth*" accept
		ether daddr & 01:00:00:00:00:00 != 00:00:00:00:00:00 accept
		ether type ip jump in4
		ether type ip6 jump in6
	}
	chain in4 {
		ip saddr != { %[3]s } return
		ip frag-off & 0x1fff != 0 return
		tcp flags & (syn | ack) == syn update @in { meta oifname . ip saddr . tcp dport counter }
		udp dport < 32768 update @in { meta oifname . ip saddr . udp dport counter }
	}
	chain in6 {
		ip6 saddr != { %[4]s } return
		tcp flags & (syn | ack) == syn update @in6 { meta oifname . ip6 saddr . tcp dport counter }
		udp dport < 32768 update @in6 { meta oifname . ip6 saddr . udp dport counter }
	}
}
`, table, strings.Join(quoted, ", "), lanPrivate4, lanPrivate6)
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
	ctx, cancel := context.WithTimeout(ctx, lanWait)
	defer cancel()
	names := m.names()
	table := lanCountTable(names)
	ports, bridges, err := c.attemptLANPorts(ctx, m.AttemptPrefix, names)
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
	for _, set := range lanSets {
		body, err := c.takeSet(ctx, table, set)
		if err != nil {
			continue
		}
		flows, err := parseLANFlows(strings.TrimSuffix(set, "6"), known, body)
		if err == nil {
			taken = append(taken, flows...)
		}
	}
	m.mu.Lock()
	m.lanPending = mergeLANFlows(append(m.lanPending, taken...))
	m.mu.Unlock()
	m.lanPorts = ports
	if len(bridges) == 0 {
		if m.lanApplied != "" || !m.lanChecked {
			if err := c.removeServicePolicy(ctx, table); err == nil {
				m.lanApplied, m.lanChecked = "", true
			}
		}
		return
	}
	rules := lanCountRules(table, bridges)
	if rules != m.lanApplied {
		if err := c.applyServicePolicy(ctx, table, rules); err != nil {
			m.logger().Warn("Attempts' traffic to the LAN not counted", "error", err)
			return
		}
		m.lanApplied, m.lanChecked = rules, true
	}
}

func lanPortsOf(body []byte, prefix, names string) (map[string]string, []string, error) {
	var instances []struct {
		Name    string                       `json:"name"`
		Config  map[string]string            `json:"config"`
		Devices map[string]map[string]string `json:"expanded_devices"`
	}
	if err := jsonInto(body, &instances); err != nil {
		return nil, nil, err
	}
	ports := map[string]string{}
	bridges := map[string]bool{}
	for _, in := range instances {
		rest, ok := strings.CutPrefix(in.Name, prefix)
		if !ok || rest == "" {
			continue
		}
		for name, d := range in.Devices {
			if d["type"] != "nic" || d["nictype"] != "bridged" || d["parent"] == "" || fabricBridge(names, d["parent"]) {
				continue
			}
			bridges[d["parent"]] = true
			if veth := in.Config["volatile."+name+".host_name"]; veth != "" {
				ports[veth] = "att_" + rest
			}
		}
	}
	return ports, slices.Sorted(maps.Keys(bridges)), nil
}

func profileBridges(body []byte, names string) ([]string, error) {
	var profile struct {
		Devices map[string]map[string]string `json:"devices"`
	}
	if err := jsonInto(body, &profile); err != nil {
		return nil, err
	}
	var out []string
	for _, d := range profile.Devices {
		if d["type"] == "nic" && d["nictype"] == "bridged" && d["parent"] != "" && !fabricBridge(names, d["parent"]) {
			out = append(out, d["parent"])
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}
