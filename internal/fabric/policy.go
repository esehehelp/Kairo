package fabric

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"kairo/internal/store"
)

type servicePolicer interface {
	applyServicePolicy(ctx context.Context, table, rules string) error
	removeServicePolicy(ctx context.Context, table string) error
	takeServiceFlows(ctx context.Context, table string) ([]byte, error)
}

const serviceFlowsSent = 4096

func servicePolicyTable(names string, vni int) string {
	return names + "svc" + strconv.Itoa(vni)
}

func ipv4s(values []string) []string {
	var out []string
	for _, v := range values {
		if a, err := netip.ParseAddr(v); err == nil && a.Is4() {
			out = append(out, a.String())
		}
	}
	return out
}

func nftSet(name, kind string, elements []string) string {
	if len(elements) == 0 {
		return fmt.Sprintf("\tset %s { type %s; }\n", name, kind)
	}
	return fmt.Sprintf("\tset %s { type %s; elements = { %s } }\n", name, kind, strings.Join(elements, ", "))
}

func servicePolicyRules(table, bridge string, p store.ServicePolicy) string {
	var pairs, ports []string
	for _, pair := range p.Pairs {
		if s, d := ipv4s([]string{pair.Src}), ipv4s([]string{pair.Dst}); len(s) == 1 && len(d) == 1 {
			pairs = append(pairs, s[0]+" . "+d[0])
		}
	}
	for _, port := range p.Ports {
		if s, d := ipv4s([]string{port.Src}), ipv4s([]string{port.Dst}); len(s) == 1 && len(d) == 1 && port.Port > 0 && port.Port <= 65535 {
			ports = append(ports, fmt.Sprintf("%s . %s . %d", s[0], d[0], port.Port))
		}
	}
	verdict, v6 := "", "\t\tether type ip6 accept\n"
	if p.Mode == store.ServicePolicyDrop {
		verdict, v6 = "\t\tdrop\n", "\t\tether type ip6 drop\n"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "table bridge %[1]s {}\ndelete table bridge %[1]s\ntable bridge %[1]s {\n", table)
	b.WriteString(nftSet("hosts", "ipv4_addr", ipv4s(p.Hosts)))
	b.WriteString(nftSet("local", "ipv4_addr", ipv4s(p.Local)))
	b.WriteString(nftSet("pairs", "ipv4_addr . ipv4_addr", pairs))
	b.WriteString(nftSet("ports", "ipv4_addr . ipv4_addr . inet_service", ports))
	b.WriteString("\tset seen { type ipv4_addr . ipv4_addr . inet_service; size 65536; flags dynamic,timeout; timeout 10m; }\n")
	fmt.Fprintf(&b, `	chain forward {
		type filter hook forward priority -5; policy accept;
		meta ibrname != %q accept
		ether type arp accept
%s		ether type != ip accept
		ip daddr != @local accept
		ip saddr @hosts accept
		ip saddr . ip daddr @pairs accept
		ip frag-off & 0x1fff != 0 accept
		meta l4proto { tcp, udp } ip saddr . ip daddr . th dport @ports accept
		meta l4proto { tcp, udp } ip daddr . ip saddr . th sport @ports accept
		meta l4proto { tcp, udp } update @seen { ip saddr . ip daddr . th dport counter }
		meta l4proto != { tcp, udp } update @seen { ip saddr . ip daddr . 0 counter }
%s	}
}
`, bridge, v6, verdict)
	return b.String()
}

type setCount struct {
	concat         []json.RawMessage
	packets, bytes int64
}

func jsonInto(raw json.RawMessage, v any) error { return json.Unmarshal(raw, v) }

func setCounts(body []byte) ([]setCount, error) {
	var listed struct {
		Nftables []struct {
			Set *struct {
				Elem []struct {
					Elem struct {
						Val struct {
							Concat []json.RawMessage `json:"concat"`
						} `json:"val"`
						Counter struct {
							Packets int64 `json:"packets"`
							Bytes   int64 `json:"bytes"`
						} `json:"counter"`
					} `json:"elem"`
				} `json:"elem"`
			} `json:"set"`
		} `json:"nftables"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		return nil, err
	}
	var out []setCount
	for _, item := range listed.Nftables {
		if item.Set == nil {
			continue
		}
		for _, e := range item.Set.Elem {
			if e.Elem.Counter.Packets == 0 {
				continue
			}
			out = append(out, setCount{concat: e.Elem.Val.Concat, packets: e.Elem.Counter.Packets, bytes: e.Elem.Counter.Bytes})
		}
	}
	return out, nil
}

func parseServiceFlows(vni int, body []byte) ([]store.ServiceFlow, error) {
	counts, err := setCounts(body)
	if err != nil {
		return nil, err
	}
	var out []store.ServiceFlow
	for _, c := range counts {
		var src, dst string
		var port int
		if len(c.concat) != 3 || jsonInto(c.concat[0], &src) != nil || jsonInto(c.concat[1], &dst) != nil || jsonInto(c.concat[2], &port) != nil {
			continue
		}
		out = append(out, store.ServiceFlow{VNI: vni, Src: src, Dst: dst, Port: port, Packets: c.packets, Bytes: c.bytes})
	}
	return out, nil
}

func (m *Manager) servicePolicy(ctx context.Context, l link, names string, seg store.FabricSegment) error {
	p, ok := l.(servicePolicer)
	if !ok {
		return nil
	}
	table := servicePolicyTable(names, seg.VNI)
	m.mu.Lock()
	applied, had := m.policies[seg.VNI]
	m.mu.Unlock()
	if seg.Policy == nil {
		if had {
			m.keepFlows(ctx, p, table, seg.VNI)
		}
		if err := p.removeServicePolicy(ctx, table); err != nil {
			return err
		}
		m.mu.Lock()
		delete(m.policies, seg.VNI)
		m.mu.Unlock()
		return nil
	}
	bridge, _ := segmentDevices(names, seg.VNI)
	rules := servicePolicyRules(table, bridge, *seg.Policy)
	if had && applied == rules {
		return nil
	}
	m.keepFlows(ctx, p, table, seg.VNI)
	if err := p.applyServicePolicy(ctx, table, rules); err != nil {
		return err
	}
	m.mu.Lock()
	if m.policies == nil {
		m.policies = map[int]string{}
	}
	m.policies[seg.VNI] = rules
	m.mu.Unlock()
	return nil
}

func resetUnsupported(err error) bool {
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "not supported") || strings.Contains(text, "syntax error")
}

func (m *Manager) keepFlows(ctx context.Context, p servicePolicer, table string, vni int) {
	body, err := p.takeServiceFlows(ctx, table)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		said := m.takeFailed[table]
		if m.takeFailed == nil {
			m.takeFailed = map[string]bool{}
		}
		m.takeFailed[table] = true
		m.mu.Unlock()
		if !said && !strings.Contains(err.Error(), "No such file") {
			msg := "service policy's counts not read"
			if resetUnsupported(err) {
				msg += " (resetting set elements needs Linux 6.5 or later)"
			}
			m.logger().Warn(msg, "table", table, "error", err)
		}
		return
	}
	m.mu.Lock()
	delete(m.takeFailed, table)
	m.mu.Unlock()
	flows, err := parseServiceFlows(vni, body)
	if err != nil || len(flows) == 0 {
		return
	}
	m.mu.Lock()
	m.pending = mergeFlows(append(m.pending, flows...))
	m.mu.Unlock()
}

func mergeFlows(flows []store.ServiceFlow) []store.ServiceFlow {
	type key struct {
		vni      int
		src, dst string
		port     int
	}
	at := map[key]int{}
	var out []store.ServiceFlow
	for _, f := range flows {
		k := key{f.VNI, f.Src, f.Dst, f.Port}
		if i, ok := at[k]; ok {
			out[i].Packets += f.Packets
			out[i].Bytes += f.Bytes
			continue
		}
		at[k] = len(out)
		out = append(out, f)
	}
	if len(out) > serviceFlowsSent {
		slices.SortStableFunc(out, func(a, b store.ServiceFlow) int { return cmp.Compare(b.Packets, a.Packets) })
		out = out[:serviceFlowsSent]
	}
	return out
}

func (m *Manager) serviceFlows(ctx context.Context, l link) ([]store.ServiceFlow, []string) {
	if p, ok := l.(servicePolicer); ok {
		m.mu.Lock()
		vnis := make([]int, 0, len(m.policies))
		for vni := range m.policies {
			vnis = append(vnis, vni)
		}
		m.mu.Unlock()
		for _, vni := range vnis {
			m.keepFlows(ctx, p, servicePolicyTable(m.names(), vni), vni)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]store.ServiceFlow(nil), m.pending...), nil
}

func (m *Manager) flowsReported(context.Context, link, []string) {
	m.mu.Lock()
	m.pending = nil
	m.lanPending = nil
	m.mu.Unlock()
}

func (m *Manager) dropServicePolicy(ctx context.Context, names string, vni int) {
	m.mu.Lock()
	_, had := m.policies[vni]
	m.mu.Unlock()
	p, ok := m.linkOf().(servicePolicer)
	if !had || !ok {
		return
	}
	table := servicePolicyTable(names, vni)
	m.keepFlows(ctx, p, table, vni)
	if err := p.removeServicePolicy(ctx, table); err != nil {
		m.logger().Warn("service policy not taken down with its segment", "vni", vni, "error", err)
		return
	}
	m.mu.Lock()
	delete(m.policies, vni)
	m.mu.Unlock()
}
