package fabric

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"kairo/internal/store"
)

var errSegmentInUse = errors.New("a container is on the segment")

const launchedSegmentKept = 10 * time.Minute

func (m *Manager) names() string {
	if m.Names == "" {
		return DefaultNames
	}
	return m.Names
}

func (m *Manager) EnsureSegment(ctx context.Context, seg store.FabricSegment) (string, error) {
	m.mu.Lock()
	view, address, link := m.view, m.address, m.link
	m.mu.Unlock()
	if !m.Routing || view.Routing == nil || address == "" || link == nil {
		return "", errors.New("this node carries no segments yet (not on the fabric, or not told to route)")
	}
	if m.Daemon {
		return "", errors.New("the daemon's node carries no attempts' segments")
	}
	m.segMu.Lock()
	defer m.segMu.Unlock()
	if err := link.ensureSegment(ctx, m.names(), seg, address, view.Routing.VXLANPort); err != nil {
		return "", err
	}
	if m.launched == nil {
		m.launched = map[int]time.Time{}
	}
	m.launched[seg.VNI] = m.now()
	return segmentDevice(m.names(), seg.VNI), nil
}

const (
	FRRRepository = "quay.io/frrouting/frr"
	FRRDigest     = "sha256:e995beaa50fdc9edb35eadcfefa29b7f062cc06f2b812613789b68fa541554d2"
)

const DefaultNames = "kf"

func suppressesARP(seg store.FabricSegment) bool {
	return seg.Purpose != "service" && seg.Purpose != "network"
}

func segmentDevices(names string, vni int) (bridge, vxlan string) {
	return names + "b" + strconv.Itoa(vni), names + "v" + strconv.Itoa(vni)
}

func SegmentNetwork(names string, vni int) string {
	return names + "-seg-" + strconv.Itoa(vni)
}

type router interface {
	apply(ctx context.Context, files map[string]string) error
	remove(ctx context.Context) error
	show(ctx context.Context, command string) ([]byte, error)
}

func (m *Manager) Show(ctx context.Context, command string) ([]byte, error) {
	m.segMu.Lock()
	r := m.router
	m.segMu.Unlock()
	if r == nil {
		return nil, fmt.Errorf("no FRR on this node")
	}
	return r.show(ctx, command)
}

func (m *Manager) applyRouting(ctx context.Context, view store.FabricView) error {
	names := m.names()
	r := view.Routing
	if !m.Routing || r == nil {
		return m.stopRouting(ctx, names)
	}
	m.segMu.Lock()
	defer m.segMu.Unlock()
	link := m.linkOf()
	want := map[int]bool{}
	for _, seg := range view.Segments {
		want[seg.VNI] = true
	}
	if err := m.removeSegments(ctx, names, want, true); err != nil {
		if m.Daemon {
			err = errors.Join(append([]error{err}, m.unhost(ctx, link, names, view, nil)...)...)
		}
		m.setAPIReady("")
		return err
	}
	var failed []error
	var hostBridges []hostBridge
	served := map[netip.Addr]namesWanted{}
	hostAt := func(seg store.FabricSegment) netip.Addr {
		if p, err := netip.ParsePrefix(seg.HostAddress); err == nil && p.Addr().Is4() {
			return p.Addr()
		}
		return netip.Addr{}
	}
	allows := func(seg store.FabricSegment) []int {
		if seg.Purpose == "service" && hostAt(seg).IsValid() {
			return m.HostPorts
		}
		return nil
	}
	inView := map[int]bool{}
	for _, seg := range view.Segments {
		inView[seg.VNI] = true
	}
	var retained []hostBridge
	have, listErr := link.segments(ctx, names)
	for _, vni := range have {
		if !inView[vni] {
			bridge, _ := segmentDevices(names, vni)
			retained = append(retained, hostBridge{name: bridge})
		}
	}
	var withdrawn []int
	for _, seg := range view.Segments {
		if seg.HostAddress != "" || seg.HostsOnly {
			continue
		}
		if m.Daemon || m.hosted[seg.VNI] {
			bridge, _ := segmentDevices(names, seg.VNI)
			retained = append(retained, hostBridge{name: bridge})
		}
		if m.hosted[seg.VNI] {
			withdrawn = append(withdrawn, seg.VNI)
		}
	}
	guard, hasGuard := link.(ingressGuard)
	guarded := hasGuard
	if listErr != nil {
		failed = append(failed, fmt.Errorf("segments on this node not listed, so not all of them can be guarded: %w", listErr))
		guarded = false
	}
	unguard := func() {
		m.setAPIReady("")
		failed = append(failed, m.unhost(ctx, link, names, view, have)...)
	}
	if guarded {
		planned := slices.Clone(retained)
		for _, seg := range view.Segments {
			if seg.HostAddress == "" {
				continue
			}
			bridge, _ := segmentDevices(names, seg.VNI)
			hb := hostBridge{name: bridge, open: seg.HostsOnly, allow: allows(seg), addr: hostAt(seg)}
			if at := hostAt(seg); seg.Purpose == "service" && !m.Daemon && m.nameServers[at] != nil {
				hb.names = at
			}
			planned = append(planned, hb)
		}
		if err := guard.guardIngress(ctx, names, m.Interface, view.Address, r.VXLANPort, m.Reach, planned); err != nil {
			failed = append(failed, fmt.Errorf("ingress guard before host addresses: %w", err))
			guarded = false
		}
	}
	if !guarded {
		unguard()
	}
	apiReady := ""
	for _, seg := range view.Segments {
		bridge, _ := segmentDevices(names, seg.VNI)
		var namesAt netip.Addr
		if host, err := netip.ParsePrefix(seg.HostAddress); err == nil && host.Addr().Is4() && seg.Purpose == "service" && !m.Daemon {
			namesAt = host.Addr()
		}
		keep := func() {
			if s := m.nameServers[namesAt]; namesAt.IsValid() && s != nil {
				served[namesAt] = namesWanted{iface: s.iface, table: tableOf(seg.Names)}
				hostBridges = append(hostBridges, hostBridge{name: s.iface, names: namesAt, open: seg.HostsOnly, allow: allows(seg), addr: hostAt(seg)})
				return
			}
			if seg.HostAddress != "" {
				hostBridges = append(hostBridges, hostBridge{name: bridge, open: seg.HostsOnly, allow: allows(seg), addr: hostAt(seg)})
			}
		}
		if !guarded && m.Daemon && !seg.HostsOnly {
			failed = append(failed, fmt.Errorf("segment %d: kept down on the daemon while the ingress guard is not in place", seg.VNI))
			continue
		}
		if err := link.ensureSegment(ctx, names, seg, view.Address, r.VXLANPort); err != nil {
			failed = append(failed, fmt.Errorf("segment %d: %w", seg.VNI, err))
			keep()
			continue
		}
		if h, ok := link.(segmentHost); ok && seg.HostAddress != "" {
			if !guarded && !seg.HostsOnly {
				failed = append(failed, fmt.Errorf("segment %d: the host's address %s is not set while the ingress guard is not in place", seg.VNI, seg.HostAddress))
				keep()
				continue
			}
			if m.hosted == nil {
				m.hosted = map[int]bool{}
			}
			m.hosted[seg.VNI] = true
			if err := h.hostOnSegment(ctx, names, seg); err != nil {
				failed = append(failed, fmt.Errorf("segment %d, the host's address %s: %w", seg.VNI, seg.HostAddress, err))
				keep()
				continue
			}
			if namesAt.IsValid() {
				served[namesAt] = namesWanted{iface: bridge, table: tableOf(seg.Names)}
			}
			hostBridges = append(hostBridges, hostBridge{name: bridge, names: namesAt, open: seg.HostsOnly, allow: allows(seg), addr: hostAt(seg)})
			if len(allows(seg)) > 0 {
				apiReady = hostAt(seg).String()
			}
		}
		if seg.Purpose == "service" {
			if err := m.servicePolicy(ctx, link, names, seg); err != nil {
				failed = append(failed, fmt.Errorf("segment %d, its policy: %w", seg.VNI, err))
			}
		}
	}
	m.serveNames(served)
	for i := range hostBridges {
		if m.nameServers[hostBridges[i].names] == nil {
			hostBridges[i].names = netip.Addr{}
		}
	}
	if guarded {
		if err := guard.guardIngress(ctx, names, m.Interface, view.Address, r.VXLANPort, m.Reach, append(slices.Clone(retained), hostBridges...)); err != nil {
			failed = append(failed, fmt.Errorf("ingress guard: %w", err))
			guarded = false
			unguard()
		}
	}
	if off, ok := link.(segmentUnhost); ok {
		for _, vni := range withdrawn {
			if err := off.hostOffSegment(ctx, names, vni, false); err != nil {
				failed = append(failed, fmt.Errorf("segment %d: the host's withdrawn address not taken off: %w", vni, err))
				continue
			}
			delete(m.hosted, vni)
		}
	}
	if m.router == nil {
		m.router = link.router(m.RouterName, m.NodeID, m.KeyFile)
	}
	if m.router == nil {
		return errors.Join(append(failed, fmt.Errorf("FRR cannot run on this node"))...)
	}
	if err := m.router.apply(ctx, frrFiles(m.NodeID, view)); err != nil {
		failed = append(failed, err)
		m.setAPIReady("")
		return errors.Join(failed...)
	}
	if guarded {
		m.setAPIReady(apiReady)
	}
	return errors.Join(failed...)
}

func (m *Manager) removeSegments(ctx context.Context, names string, want map[int]bool, keepLaunched bool) error {
	have, err := m.linkOf().segments(ctx, names)
	if err != nil {
		return err
	}
	for _, vni := range have {
		if want[vni] {
			continue
		}
		if at, ok := m.launched[vni]; keepLaunched && ok && m.now().Sub(at) < launchedSegmentKept {
			continue
		}
		delete(m.launched, vni)
		err := m.linkOf().removeSegment(ctx, names, vni)
		switch {
		case errors.Is(err, errSegmentInUse):
			m.logger().Debug("segment kept while a container is on it", "vni", vni)
		case err != nil:
			m.logger().Warn("segment not taken down (taken down at a later sync)", "vni", vni, "error", err)
		default:
			m.dropServicePolicy(ctx, names, vni)
		}
	}
	return nil
}

func (m *Manager) stopRouting(ctx context.Context, names string) error {
	link := m.currentLink()
	if link == nil {
		return nil
	}
	m.segMu.Lock()
	defer m.segMu.Unlock()
	m.setAPIReady("")
	if m.router == nil && m.RouterName != "" {
		m.router = link.router(m.RouterName, m.NodeID, m.KeyFile)
	}
	var err error
	if m.router != nil {
		err = m.router.remove(ctx)
	}
	m.serveNames(nil)
	return errors.Join(err, m.removeSegments(ctx, names, nil, false))
}

type ingressGuard interface {
	guardIngress(ctx context.Context, names, iface, address string, vxlanPort int, reach []netip.AddrPort, hostBridges []hostBridge) error
}

type hostBridge struct {
	name  string
	names netip.Addr
	open  bool
	allow []int
	addr  netip.Addr
}

func (m *Manager) unhost(ctx context.Context, link link, names string, view store.FabricView, have []int) []error {
	off, ok := link.(segmentUnhost)
	if !ok {
		return nil
	}
	var failed []error
	inView := map[int]bool{}
	for _, seg := range view.Segments {
		inView[seg.VNI] = true
		if !seg.HostsOnly && (seg.HostAddress != "" || m.Daemon || m.hosted[seg.VNI]) {
			if err := off.hostOffSegment(ctx, names, seg.VNI, m.Daemon); err != nil {
				failed = append(failed, fmt.Errorf("segment %d: the host not taken off it while unguarded: %w", seg.VNI, err))
			}
		}
	}
	others := slices.Clone(have)
	for vni := range m.hosted {
		others = append(others, vni)
	}
	slices.Sort(others)
	for _, vni := range slices.Compact(others) {
		if !inView[vni] {
			if err := off.hostOffSegment(ctx, names, vni, m.Daemon); err != nil {
				failed = append(failed, fmt.Errorf("segment %d, no longer wanted: the host not taken off it while unguarded: %w", vni, err))
			}
		}
	}
	return failed
}

type segmentUnhost interface {
	hostOffSegment(ctx context.Context, names string, vni int, down bool) error
}

type segmentHost interface {
	hostOnSegment(ctx context.Context, names string, seg store.FabricSegment) error
}

func frrFiles(node string, view store.FabricView) map[string]string {
	r := view.Routing
	address := view.Address
	var c strings.Builder
	fmt.Fprintf(&c, "! made by the Kairo agent (issue #47): changes are overwritten\n")
	c.WriteString("frr defaults datacenter\n")
	fmt.Fprintf(&c, "hostname %s\n", node)
	c.WriteString("log stdout informational\nservice integrated-vtysh-config\n!\n")
	fmt.Fprintf(&c, "router bgp %d\n", r.ASN)
	fmt.Fprintf(&c, " bgp router-id %s\n", address)
	c.WriteString(" no bgp default ipv4-unicast\n")
	reflectors := slices.Clone(r.Reflectors)
	slices.Sort(reflectors)
	if r.Reflector && len(reflectors) > 0 {
		fmt.Fprintf(&c, " bgp cluster-id %s\n", reflectors[0])
	}
	c.WriteString(" neighbor fabric peer-group\n neighbor fabric remote-as internal\n")
	fmt.Fprintf(&c, " neighbor fabric update-source %s\n", address)
	c.WriteString(" neighbor fabric bfd\n")
	if r.Reflector {
		fmt.Fprintf(&c, " bgp listen range %s peer-group fabric\n", view.Prefix)
	}
	for _, rr := range reflectors {
		if rr != address {
			fmt.Fprintf(&c, " neighbor %s peer-group fabric\n", rr)
		}
	}
	c.WriteString(" !\n address-family l2vpn evpn\n  neighbor fabric activate\n")
	if r.Reflector {
		c.WriteString("  neighbor fabric route-reflector-client\n")
	}
	c.WriteString("  advertise-all-vni\n  advertise-svi-ip\n exit-address-family\nexit\n!\n")
	daemons := "zebra=yes\nbgpd=yes\nbfdd=yes\nvtysh_enable=yes\n" +
		"zebra_options=\"  -A 127.0.0.1 -s 90000000\"\n" +
		"mgmtd_options=\"  -A 127.0.0.1\"\n" +
		"bgpd_options=\"   -A 127.0.0.1 -l " + address + "\"\n" +
		"staticd_options=\"-A 127.0.0.1\"\n" +
		"bfdd_options=\"   -A 127.0.0.1\"\n"
	return map[string]string{
		"frr.conf":   c.String(),
		"daemons":    daemons,
		"vtysh.conf": "service integrated-vtysh-config\n",
	}
}

func ingressRules(names, iface, address string, vxlanPort int, reach []netip.AddrPort, hostBridges []hostBridge) string {
	table := names + "fabric"
	to := ""
	if a, err := netip.ParseAddr(address); err == nil {
		family := "ip"
		if a.Is6() && !a.Is4In6() {
			family = "ip6"
		}
		to = fmt.Sprintf("%s daddr %s ", family, a.Unmap())
	}
	var allowed strings.Builder
	for _, a := range reach {
		family := "ip"
		if a.Addr().Is6() && !a.Addr().Is4In6() {
			family = "ip6"
		}
		fmt.Fprintf(&allowed, "\t\toifname %q %s daddr %s tcp dport %d accept\n", iface, family, a.Addr().Unmap(), a.Port())
	}
	var hostIn, hostRouted strings.Builder
	for _, hb := range hostBridges {
		b := hb.name
		fmt.Fprintf(&hostIn, "\t\tiifname %q ct state established,related ct direction reply accept\n", b)
		if hb.names.Is4() {
			fmt.Fprintf(&hostIn, "\t\tiifname %[1]q ip daddr %[2]s udp dport %[3]d accept\n\t\tiifname %[1]q ip daddr %[2]s tcp dport %[3]d accept\n\t\tiifname %[1]q ip daddr %[4]s udp dport %[5]d accept\n",
				b, hb.names, dnsPort, mdnsGroup, mdnsPort)
		}
		if hb.addr.Is4() {
			for _, port := range hb.allow {
				fmt.Fprintf(&hostIn, "\t\tiifname %q ip daddr %s tcp dport %d accept\n", b, hb.addr, port)
			}
		}
		if hb.open {
			fmt.Fprintf(&hostIn, "\t\tiifname %q accept\n", b)
		} else {
			fmt.Fprintf(&hostIn, "\t\tiifname %q drop\n", b)
		}
		fmt.Fprintf(&hostRouted, "\t\tiifname %q oifname != %q drop\n\t\toifname %q iifname != %q drop\n", b, b, b, b)
	}
	return fmt.Sprintf(`table inet %[1]s {}
delete table inet %[1]s
table inet %[1]s {
	chain input {
		type filter hook input priority -10; policy accept;
		%[5]sudp dport { %[3]d, 3784, 3785, 4784 } iifname != %[2]q drop
		%[5]stcp dport 179 iifname != %[2]q drop
%[6]s	}
	chain forward {
		type filter hook forward priority -10; policy accept;
%[7]s		iifname %[2]q ct state established,related accept
%[4]s		oifname %[2]q drop
		iifname %[2]q drop
	}
}
`, table, iface, vxlanPort, allowed.String(), to, hostIn.String(), hostRouted.String())
}
