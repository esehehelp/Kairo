package datalink

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"
)

type Link struct {
	Peer      string
	Interface string
}

func Address(nodeID string) netip.Addr {
	sum := sha256.Sum256([]byte("kairo data link\x00" + nodeID))
	b := [16]byte{0: 0xfe, 1: 0x80}
	copy(b[8:], sum[:8])
	return netip.AddrFrom16(b)
}

const (
	probeTimeout = 500 * time.Millisecond
	dialTimeout  = 2 * time.Second
	retryAfter   = 30 * time.Second
	proofLasts   = 30 * time.Second
)

type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

type Dialer struct {
	Links  []Link
	TLS    *tls.Config
	Next   DialFunc
	NodeAt func(host string) string
	Logger *slog.Logger
	Now    func() time.Time

	ready  func(iface string) bool
	target func(l Link, port string) (string, bool)

	mu      sync.Mutex
	paths   map[string]path
	proving map[string]chan struct{}
}

type path struct {
	link    int
	checked time.Time
}

type carried struct{ net.Conn }

func Over(conn net.Conn) bool {
	for conn != nil {
		switch c := conn.(type) {
		case *carried:
			return true
		case interface{ NetConn() net.Conn }:
			conn = c.NetConn()
		default:
			return false
		}
	}
	return false
}

func (d *Dialer) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

func (d *Dialer) logger() *slog.Logger {
	if d.Logger != nil {
		return d.Logger
	}
	return slog.Default()
}

func (d *Dialer) next(ctx context.Context, network, addr string) (net.Conn, error) {
	if d.Next != nil {
		return d.Next(ctx, network, addr)
	}
	return (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext(ctx, network, addr)
}

func zoneOf(all []net.Interface, iface string) (string, error) {
	zone := ""
	for _, i := range all {
		if i.Name == iface {
			zone = strconv.Itoa(i.Index)
		}
	}
	if zone == "" {
		return "", fmt.Errorf("no interface %s", iface)
	}
	for _, i := range all {
		if i.Name == zone && i.Name != iface {
			return "", fmt.Errorf("the index of %s, %s, is the name of another interface, so an address on %s cannot be told from one on that interface", iface, zone, iface)
		}
	}
	return zone, nil
}

func usable(iface string) (string, bool) {
	all, err := net.Interfaces()
	if err != nil {
		return "", false
	}
	for _, i := range all {
		if i.Name == iface && (i.Flags&net.FlagUp == 0 || i.Flags&net.FlagRunning == 0) {
			return "", false
		}
	}
	zone, err := zoneOf(all, iface)
	return zone, err == nil
}

func Ready(iface string) bool {
	_, ok := usable(iface)
	return ok
}

func (d *Dialer) isReady(iface string) bool {
	if d.ready != nil {
		return d.ready(iface)
	}
	return Ready(iface)
}

func (d *Dialer) targetOf(l Link, port string) (string, bool) {
	if d.target != nil {
		return d.target(l, port)
	}
	zone, ok := usable(l.Interface)
	if !ok {
		return "", false
	}
	return net.JoinHostPort(Address(l.Peer).WithZone(zone).String(), port), true
}

func (d *Dialer) candidates(host string) []int {
	node := ""
	if d.NodeAt != nil {
		node = d.NodeAt(host)
	}
	var out []int
	for i, l := range d.Links {
		if (node == "" || l.Peer == node) && d.isReady(l.Interface) {
			out = append(out, i)
		}
	}
	return out
}

func (d *Dialer) connect(ctx context.Context, l Link, port string) (net.Conn, error) {
	target, ok := d.targetOf(l, port)
	if !ok {
		return nil, fmt.Errorf("interface %s is not ready", l.Interface)
	}
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	conn, err := (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext(ctx, "tcp", target)
	if err != nil {
		return nil, err
	}
	return &carried{conn}, nil
}

func (d *Dialer) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || len(d.Links) == 0 || network != "tcp" && network != "tcp4" && network != "tcp6" {
		return d.next(ctx, network, addr)
	}
	candidates := d.candidates(host)
	for {
		d.mu.Lock()
		p, known := d.paths[addr]
		if !known {
			p.link = -1
		}
		age := d.now().Sub(p.checked)
		switch {
		case known && p.link < 0 && age < retryAfter:
			d.mu.Unlock()
			return d.next(ctx, network, addr)
		case p.link >= 0 && age < proofLasts && slices.Contains(candidates, p.link):
			d.mu.Unlock()
			return d.cached(ctx, network, addr, port, p)
		}
		if wait, busy := d.proving[addr]; busy {
			d.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if d.proving == nil {
			d.proving = map[string]chan struct{}{}
		}
		done := make(chan struct{})
		d.proving[addr] = done
		d.mu.Unlock()
		conn, usual, err := d.proveOver(ctx, addr, host, port, candidates, p, done)
		if usual {
			return d.next(ctx, network, addr)
		}
		return conn, err
	}
}

func (d *Dialer) cached(ctx context.Context, network, addr, port string, p path) (net.Conn, error) {
	l := d.Links[p.link]
	conn, err := d.connect(ctx, l, port)
	if err == nil {
		return conn, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	d.logger().Warn("data link: the peer is no longer reached over the link; transfers go the usual way", "peer", l.Peer, "interface", l.Interface, "endpoint", addr, "error", err)
	d.setIf(addr, p, -1)
	return d.next(ctx, network, addr)
}

func (d *Dialer) proveOver(ctx context.Context, addr, host, port string, candidates []int, p path, done chan struct{}) (net.Conn, bool, error) {
	defer func() {
		d.mu.Lock()
		if d.proving[addr] == done {
			delete(d.proving, addr)
		}
		d.mu.Unlock()
		close(done)
	}()
	if link := d.prove(ctx, candidates, host, port, addr); link >= 0 {
		l := d.Links[link]
		if conn, err := d.connect(ctx, l, port); err == nil {
			d.set(addr, link)
			if link != p.link {
				d.logger().Info("data link: transfers with the peer go over the link", "peer", l.Peer, "interface", l.Interface, "endpoint", addr)
			}
			return conn, false, nil
		}
	}
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	if p.link >= 0 {
		l := d.Links[p.link]
		d.logger().Warn("data link: the endpoint is no longer served over the link; transfers go the usual way", "peer", l.Peer, "interface", l.Interface, "endpoint", addr)
	}
	d.set(addr, -1)
	return nil, true, nil
}

func (d *Dialer) setIf(addr string, was path, link int) {
	d.mu.Lock()
	if d.paths[addr] == was {
		d.paths[addr] = path{link: link, checked: d.now()}
	}
	d.mu.Unlock()
}

func (d *Dialer) set(addr string, link int) {
	d.mu.Lock()
	if d.paths == nil {
		d.paths = map[string]path{}
	}
	d.paths[addr] = path{link: link, checked: d.now()}
	d.mu.Unlock()
}

func (d *Dialer) prove(ctx context.Context, candidates []int, host, port, addr string) int {
	if len(candidates) == 0 {
		return -1
	}
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	type result struct {
		link int
		err  error
	}
	results := make(chan result, len(candidates))
	for _, i := range candidates {
		go func() { results <- result{i, d.probe(ctx, d.Links[i], host, port)} }()
	}
	for range candidates {
		r := <-results
		if r.err == nil {
			return r.link
		}
		l := d.Links[r.link]
		d.logger().Debug("data link: the endpoint is not served over the link", "peer", l.Peer, "interface", l.Interface, "endpoint", addr, "error", r.err)
	}
	return -1
}

func (d *Dialer) probe(ctx context.Context, l Link, host, port string) error {
	target, ok := d.targetOf(l, port)
	if !ok {
		return fmt.Errorf("interface %s is not ready", l.Interface)
	}
	cfg := &tls.Config{}
	if d.TLS != nil {
		cfg = d.TLS.Clone()
	}
	cfg.ServerName = host
	cfg.NextProtos = nil
	conn, err := (&tls.Dialer{Config: cfg}).DialContext(ctx, "tcp", target)
	if err != nil {
		return err
	}
	return conn.Close()
}

func Check(node string, links []Link) error {
	seen := map[string]bool{}
	for _, l := range links {
		switch {
		case l.Peer == "" || l.Interface == "":
			return fmt.Errorf("data_links: each names its peer (the node at the other end) and its interface (this host's)")
		case l.Peer == node:
			return fmt.Errorf("data_links: peer %s is this node", l.Peer)
		case seen[l.Peer]:
			return fmt.Errorf("data_links: peer %s is named twice", l.Peer)
		case !validInterface(l.Interface):
			return fmt.Errorf("data_links: interface %q of the link to %s: an interface's name as the system has it (%s; no %% or control character)", l.Interface, l.Peer, interfaceNameRule)
		}
		seen[l.Peer] = true
	}
	return nil
}

func validInterface(name string) bool {
	if name == "" || name == "." || name == ".." || !utf8.ValidString(name) || !interfaceNameFits(name) {
		return false
	}
	for _, c := range name {
		if c < ' ' || c == 0x7f || c == '%' {
			return false
		}
	}
	return true
}
