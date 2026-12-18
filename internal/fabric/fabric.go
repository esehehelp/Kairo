package fabric

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"kairo/internal/datalink"
	"kairo/internal/secfile"
	"kairo/internal/store"
)

const (
	DefaultInterface  = "kairo0"
	DefaultListenPort = 51820
	MTU               = 1420
)

const (
	syncEvery = 30 * time.Second
	onceLimit = 2 * time.Minute
)

const (
	handshakeFresh = 3 * time.Minute
	endpointTrial  = 30 * time.Second
)

type Manager struct {
	hosted             map[int]bool
	Daemon             bool
	HostPorts          []int
	apiReady           string
	problems           []string
	Interface          string
	ListenPort         int
	KeyFile            string
	Endpoints          []string
	ProbePort          int
	RelayFrom, RelayTo int
	Routing            bool
	NodeID             string
	Names              string
	RouterName         string
	Metered            bool
	Reach              []netip.AddrPort
	NamesPort          int
	Sync               func(ctx context.Context, self store.FabricSelf) (store.FabricView, error)
	Report             func(ctx context.Context, report store.FabricLinksReport) error
	Logger             *slog.Logger
	Now                func() time.Time

	link link

	mu          sync.Mutex
	public      string
	address     string
	peers       map[string]*peerState
	view        store.FabricView
	received    []store.FabricReceived
	reported    time.Time
	relays      relays
	router      router
	segMu       sync.Mutex
	launched    map[int]time.Time
	sampled     map[string]time.Time
	sent        []store.FabricReceived
	syncedAt    time.Time
	mapped      []string
	mappedAt    time.Time
	mapError    string
	mapping     bool
	mapTried    time.Time
	stunUp      bool
	stunChecked bool

	nameServers map[netip.Addr]*nameServer
	namesFailed map[netip.Addr]string
	resolvers   hostResolvers

	policies   map[int]string
	pending    []store.ServiceFlow
	takeFailed map[string]bool

	AttemptPrefix string
	DataLinks     []datalink.Link
	readFacts     func(iface string) datalink.Facts
	setMTU        func(ctx context.Context, iface string, mtu int) error
	mtuSaid       map[string]string
	lanPorts      map[string]string
	lanApplied    string
	lanPending    []store.LANFlow
	lanFailed     bool
	lanChecked    bool
}

type peerState struct {
	endpoint int
	since    time.Time
}

type peerSeen struct {
	handshake time.Time
	endpoint  string
}

type link interface {
	ensure(ctx context.Context, name, address string, bits int, keyFile string, port int) error
	peers(ctx context.Context, name string) (map[string]peerSeen, error)
	setPeer(ctx context.Context, name, publicKey, address, endpoint string) error
	removePeer(ctx context.Context, name, publicKey string) error
	segments(ctx context.Context, names string) ([]int, error)
	ensureSegment(ctx context.Context, names string, seg store.FabricSegment, local string, port int) error
	removeSegment(ctx context.Context, names string, vni int) error
	router(name, hostname, keyFile string) router
}

func (m *Manager) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

func (m *Manager) logger() *slog.Logger {
	if m.Logger != nil {
		return m.Logger
	}
	return slog.Default()
}

func (m *Manager) Address() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.address
}

func (m *Manager) OnFabric(host string) bool {
	m.mu.Lock()
	prefix := m.view.Prefix
	m.mu.Unlock()
	p, err := store.ParseFabricPrefix(prefix)
	if err != nil {
		return false
	}
	a, err := netip.ParseAddr(host)
	return err == nil && p.Contains(a)
}

func (m *Manager) NodeAt(host string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.view.Peers {
		if p.Address == host {
			return p.NodeID
		}
	}
	return ""
}

func KnownAddress(keyFile string) string {
	b, err := os.ReadFile(keyFile + ".address")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func key(keyFile string) (string, error) {
	b, err := os.ReadFile(keyFile)
	if errors.Is(err, os.ErrNotExist) {
		priv, err := ecdh.X25519().GenerateKey(rand.Reader)
		if err != nil {
			return "", err
		}
		if err := os.MkdirAll(filepath.Dir(keyFile), 0o700); err != nil {
			return "", err
		}
		if err := os.WriteFile(keyFile, []byte(base64.StdEncoding.EncodeToString(priv.Bytes())+"\n"), 0o600); err != nil {
			return "", err
		}
		if err := secfile.Restrict(keyFile); err != nil {
			return "", err
		}
		return base64.StdEncoding.EncodeToString(priv.PublicKey().Bytes()), nil
	}
	if err != nil {
		return "", err
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(b)))
	if err != nil || len(raw) != 32 {
		return "", fmt.Errorf("fabric key %s: not a WireGuard key (32 bytes of base64)", keyFile)
	}
	priv, err := ecdh.X25519().NewPrivateKey(raw)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(priv.PublicKey().Bytes()), nil
}

func (m *Manager) Restore(ctx context.Context) error {
	b, err := os.ReadFile(m.KeyFile + ".view")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var view store.FabricView
	if err := json.Unmarshal(b, &view); err != nil {
		return fmt.Errorf("fabric view %s: %w", m.KeyFile+".view", err)
	}
	if _, err := key(m.KeyFile); err != nil {
		return err
	}
	return m.apply(ctx, view)
}

type restartable interface {
	restarted(ctx context.Context) bool
}

func (m *Manager) Once(ctx context.Context) error {
	if m.public == "" {
		public, err := key(m.KeyFile)
		if err != nil {
			return err
		}
		m.public = public
	}
	if r, ok := m.linkOf().(restartable); ok && r.restarted(ctx) {
		m.mu.Lock()
		last := m.view
		m.mu.Unlock()
		if last.Prefix != "" {
			m.logger().Warn("fabric: the VM that holds this node's fabric started again; setting it up again from the last view")
			if err := m.apply(ctx, last); err != nil {
				m.logger().Warn("fabric: not set up again from the last view", "error", err)
			}
		}
	}
	view, err := m.Sync(ctx, store.FabricSelf{PublicKey: m.public, ListenPort: m.ListenPort, Endpoints: m.Endpoints, Reflexive: m.reflexive(ctx), ProbePort: m.ProbePort,
		RelayFrom: m.RelayFrom, RelayTo: m.RelayTo, Routing: m.Routing, Metered: m.Metered, DataLinks: m.dataLinkFacts()})
	if err != nil {
		if _, ok := m.linkOf().(restartable); ok {
			m.mu.Lock()
			last := m.view
			m.mu.Unlock()
			if last.Prefix != "" {
				if aerr := m.apply(ctx, last); aerr != nil {
					m.logger().Warn("fabric: not set up again from the last view", "error", aerr)
				}
			}
		}
		return fmt.Errorf("fabric: %w", err)
	}
	m.mu.Lock()
	m.syncedAt = m.now()
	fresh := slices.DeleteFunc(slices.Clone(view.Problems), func(p string) bool { return slices.Contains(m.problems, p) })
	m.problems = view.Problems
	m.mu.Unlock()
	for _, p := range fresh {
		m.logger().Warn("fabric: the daemon's declaration has a problem", "problem", p)
	}
	if b, err := json.Marshal(view); err == nil {
		if err := os.WriteFile(m.KeyFile+".view", b, 0o600); err != nil {
			return err
		}
	}
	return m.apply(ctx, view)
}

func (m *Manager) linkOf() link {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.link == nil {
		m.link = newLink()
	}
	return m.link
}

func (m *Manager) currentLink() link {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.link
}

func (m *Manager) apply(ctx context.Context, view store.FabricView) error {
	p, err := store.ParseFabricPrefix(view.Prefix)
	if err != nil {
		return err
	}
	m.mu.Lock()
	changed := m.address != view.Address
	m.address, m.view = view.Address, view
	m.mu.Unlock()
	if changed {
		if KnownAddress(m.KeyFile) != view.Address {
			if err := os.WriteFile(m.KeyFile+".address", []byte(view.Address+"\n"), 0o600); err != nil {
				return err
			}
			m.logger().Info("fabric address given", "address", view.Address, "prefix", view.Prefix)
		}
	}
	if err := m.linkOf().ensure(ctx, m.Interface, view.Address, p.Bits(), m.KeyFile, m.ListenPort); err != nil {
		return fmt.Errorf("fabric interface %s: %w", m.Interface, err)
	}
	if err := m.setPeers(ctx, view.Peers); err != nil {
		return err
	}
	m.relays.mu.Lock()
	if m.relays.ctx == nil {
		m.relays.ctx = context.Background()
	}
	m.relays.mu.Unlock()
	m.relays.set(view.Relays, m.logger().Info)
	m.sampleAsked(view.Measure)
	m.alignDataLinks(ctx, view.DataLinks)
	if err := m.applyRouting(ctx, view); err != nil {
		m.routingNotApplied(ctx, err)
	}
	return nil
}

func (m *Manager) routingNotApplied(ctx context.Context, err error) {
	if errors.Is(ctx.Err(), context.Canceled) {
		m.logger().Info("fabric routing pass cut short: stopping", "error", err)
		return
	}
	m.logger().Warn("fabric routing not applied", "error", err)
}

func endpointsOf(peer store.FabricNode) []string {
	out := append([]string(nil), peer.Endpoints...)
	for _, mapped := range peer.Reflexive {
		if !slices.Contains(out, mapped) {
			out = append(out, mapped)
		}
	}
	if peer.RelayEndpoint != "" {
		out = append(out, peer.RelayEndpoint)
	}
	return out
}

func (m *Manager) setPeers(ctx context.Context, peers []store.FabricNode) error {
	link := m.linkOf()
	current, err := link.peers(ctx, m.Interface)
	if err != nil {
		return err
	}
	t := m.now()
	m.mu.Lock()
	if m.peers == nil {
		m.peers = map[string]*peerState{}
	}
	m.mu.Unlock()
	want := map[string]bool{}
	for _, peer := range peers {
		want[peer.PublicKey] = true
		endpoints := endpointsOf(peer)
		m.mu.Lock()
		st, ok := m.peers[peer.PublicKey]
		if !ok {
			st = &peerState{since: t}
			m.peers[peer.PublicKey] = st
		}
		seen, on := current[peer.PublicKey]
		reached := on && !seen.handshake.IsZero() && t.Sub(seen.handshake) < handshakeFresh
		endpoint := ""
		if !reached && len(endpoints) > 0 {
			if ok && t.Sub(st.since) >= endpointTrial {
				st.endpoint, st.since = (st.endpoint+1)%len(endpoints), t
			}
			endpoint = endpoints[st.endpoint%len(endpoints)]
		}
		m.mu.Unlock()
		if err := link.setPeer(ctx, m.Interface, peer.PublicKey, peer.Address, endpoint); err != nil {
			return err
		}
	}
	for key := range current {
		if !want[key] {
			if err := link.removePeer(ctx, m.Interface, key); err != nil {
				return err
			}
			m.mu.Lock()
			delete(m.peers, key)
			m.mu.Unlock()
		}
	}
	return nil
}

const reportEvery = time.Minute

func (m *Manager) Received(addr string, bytes int64, took time.Duration) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.view.Peers {
		if p.Address == host {
			m.received = append(m.received, store.FabricReceived{From: p.NodeID, Bytes: bytes, Seconds: took.Seconds()})
			if len(m.received) > 256 {
				m.received = m.received[len(m.received)-256:]
			}
			return
		}
	}
}

func probe(ctx context.Context, addr string) *float64 {
	var best time.Duration
	for range 3 {
		start := time.Now()
		dialer := net.Dialer{Timeout: 2 * time.Second}
		c, err := dialer.DialContext(ctx, "tcp", addr)
		if err != nil {
			continue
		}
		took := time.Since(start)
		c.Close()
		if best == 0 || took < best {
			best = took
		}
	}
	if best == 0 {
		return nil
	}
	ms := float64(best.Microseconds()) / 1000
	return &ms
}

func (m *Manager) report(ctx context.Context) error {
	link := m.currentLink()
	if m.Report == nil || link == nil {
		return nil
	}
	current, err := link.peers(ctx, m.Interface)
	if err != nil {
		return err
	}
	m.mu.Lock()
	peers := append([]store.FabricNode(nil), m.view.Peers...)
	received, sent := m.received, m.sent
	m.received, m.sent = nil, nil
	m.mu.Unlock()
	flows, read := m.serviceFlows(ctx, link)
	report := store.FabricLinksReport{Peers: []store.FabricPeerSeen{}, Received: received, Sent: sent, ServiceFlows: flows, LANFlows: m.lanFlows(ctx, link)}
	for _, p := range peers {
		seen := current[p.PublicKey]
		peer := store.FabricPeerSeen{Node: p.NodeID, Path: store.FabricPathDirect, Endpoint: seen.endpoint}
		if p.RelayEndpoint != "" && seen.endpoint == p.RelayEndpoint {
			peer.Path = store.FabricPathRelay
		}
		if !seen.handshake.IsZero() {
			peer.HandshakeAt = seen.handshake.UTC().Format(time.RFC3339Nano)
		}
		if p.ProbePort > 0 && !seen.handshake.IsZero() {
			addr := net.JoinHostPort(p.Address, fmt.Sprint(p.ProbePort))
			if pr, ok := link.(prober); ok {
				peer.RTTMillis = pr.probeFrom(ctx, addr)
			} else {
				peer.RTTMillis = probe(ctx, addr)
			}
		}
		report.Peers = append(report.Peers, peer)
	}
	if err := m.Report(ctx, report); err != nil {
		m.mu.Lock()
		m.received = append(received, m.received...)
		m.sent = append(sent, m.sent...)
		m.mu.Unlock()
		return err
	}
	m.flowsReported(ctx, link, read)
	return nil
}

func (m *Manager) Run(ctx context.Context) {
	ticker := time.NewTicker(syncEvery)
	defer ticker.Stop()
	m.relays.mu.Lock()
	m.relays.ctx = ctx
	m.relays.mu.Unlock()
	defer m.relays.set(nil, m.logger().Info)
	for {
		once, cancel := context.WithTimeout(ctx, onceLimit)
		if err := m.Once(once); err != nil && ctx.Err() == nil {
			m.logger().Warn("fabric sync failed", "error", err)
		}
		cancel()
		if t := m.now(); t.Sub(m.reported) >= reportEvery {
			if err := m.report(ctx); err != nil && ctx.Err() == nil {
				m.logger().Warn("fabric links not said", "error", err)
			} else {
				m.reported = t
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
