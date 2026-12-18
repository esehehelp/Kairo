// Package datalink sends a node's transfers to a peer over a cable between the two (USB4, an Ethernet cable from port to port),
// beside the fabric: only what the pack client fetches goes there, and everything else stays where it was.
package datalink

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"
)

// Link is one end's declaration: the node at the other end, and this host's interface of the cable.
type Link struct {
	Peer      string
	Interface string
}

// Address is the link-local address a node takes on every interface of its links. It comes from the node's id alone,
// so each end knows the other's without asking anyone.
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
)

type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// Dialer stands before the pack client's dialer. A connection to a peer's transfer endpoint goes to the peer's address on the
// link once the server there has shown the certificate of that endpoint; the request and its TLS name are unchanged.
type Dialer struct {
	Links []Link
	// TLS verifies the server found on a link, as the pack client verifies the endpoint.
	TLS *tls.Config
	// Next dials everything a link does not carry (nil: the network).
	Next DialFunc
	// NodeAt, when set, names the node that serves at a host, so only that node's link is tried ("": not known, every link is tried).
	NodeAt func(host string) string
	Logger *slog.Logger
	Now    func() time.Time

	// ready and target are replaced in tests.
	ready  func(iface string) bool
	target func(l Link, port string) string

	mu    sync.Mutex
	paths map[string]*path
}

type path struct {
	link    int
	checked time.Time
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

func (d *Dialer) isReady(iface string) bool {
	if d.ready != nil {
		return d.ready(iface)
	}
	return Ready(iface)
}

// Ready says whether an interface is up with a carrier.
func Ready(iface string) bool {
	i, err := net.InterfaceByName(iface)
	return err == nil && i.Flags&net.FlagUp != 0 && i.Flags&net.FlagRunning != 0
}

func (d *Dialer) targetOf(l Link, port string) string {
	if d.target != nil {
		return d.target(l, port)
	}
	// The zone is the interface's index as it is now: the net package remembers the index of a name for a minute,
	// and a USB4 interface gets a new one each time its cable goes in.
	zone := l.Interface
	if i, err := net.InterfaceByName(l.Interface); err == nil {
		zone = strconv.Itoa(i.Index)
	}
	return net.JoinHostPort(Address(l.Peer).WithZone(zone).String(), port)
}

// candidates lists the links that may lead to host, in the order declared.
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

func (d *Dialer) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || len(d.Links) == 0 || network != "tcp" && network != "tcp4" && network != "tcp6" {
		return d.next(ctx, network, addr)
	}
	d.mu.Lock()
	if d.paths == nil {
		d.paths = map[string]*path{}
	}
	p := d.paths[addr]
	if p == nil {
		p = &path{link: -1}
		d.paths[addr] = p
	}
	link, checked := p.link, p.checked
	d.mu.Unlock()
	if link >= 0 {
		l := d.Links[link]
		if d.isReady(l.Interface) {
			try, cancel := context.WithTimeout(ctx, dialTimeout)
			conn, err := (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext(try, "tcp", d.targetOf(l, port))
			cancel()
			if err == nil {
				return conn, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			d.logger().Warn("data link: the peer is no longer reached over the link; transfers go the usual way", "peer", l.Peer, "interface", l.Interface, "endpoint", addr, "error", err)
		} else {
			d.logger().Warn("data link: the link is down; transfers go the usual way", "peer", l.Peer, "interface", l.Interface, "endpoint", addr)
		}
		d.set(addr, -1)
		return d.next(ctx, network, addr)
	}
	if !checked.IsZero() && d.now().Sub(checked) < retryAfter {
		return d.next(ctx, network, addr)
	}
	for _, i := range d.candidates(host) {
		l := d.Links[i]
		if err := d.probe(ctx, l, host, port); err != nil {
			d.logger().Debug("data link: the endpoint is not served over the link", "peer", l.Peer, "interface", l.Interface, "endpoint", addr, "error", err)
			continue
		}
		try, cancel := context.WithTimeout(ctx, dialTimeout)
		conn, err := (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext(try, "tcp", d.targetOf(l, port))
		cancel()
		if err != nil {
			continue
		}
		d.set(addr, i)
		d.logger().Info("data link: transfers with the peer go over the link", "peer", l.Peer, "interface", l.Interface, "endpoint", addr)
		return conn, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	d.set(addr, -1)
	return d.next(ctx, network, addr)
}

func (d *Dialer) set(addr string, link int) {
	d.mu.Lock()
	d.paths[addr] = &path{link: link, checked: d.now()}
	d.mu.Unlock()
}

// probe completes a TLS handshake with the server at the peer's address on the link, under the name of the endpoint asked for.
// Only the node that holds that endpoint's certificate passes, whatever is plugged into the cable.
func (d *Dialer) probe(ctx context.Context, l Link, host, port string) error {
	cfg := &tls.Config{}
	if d.TLS != nil {
		cfg = d.TLS.Clone()
	}
	cfg.ServerName = host
	cfg.NextProtos = nil
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	conn, err := (&tls.Dialer{Config: cfg}).DialContext(ctx, "tcp", d.targetOf(l, port))
	if err != nil {
		return err
	}
	return conn.Close()
}

// Carries says whether connections to a transfer endpoint go over a link now.
func (d *Dialer) Carries(addr string) bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	p := d.paths[addr]
	return p != nil && p.link >= 0
}

// Check reports a problem with the declaration of links on a node.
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
			return fmt.Errorf("data_links: interface %q of the link to %s: an interface's name as the system has it (at most %d characters, no %% or control character; on Linux no / or space either)", l.Interface, l.Peer, maxInterfaceName)
		}
		seen[l.Peer] = true
	}
	return nil
}

// validInterface holds a name to what the system's interfaces can be called: a Linux name is short and plain,
// a Windows adapter's has spaces and any letters ("イーサネット 3").
func validInterface(name string) bool {
	if name == "" || len(name) > maxInterfaceName || name == "." || name == ".." {
		return false
	}
	for _, c := range name {
		if c < ' ' || c == 0x7f || c == '%' {
			return false
		}
		if maxInterfaceName == 15 && (c == ' ' || c == '/' || c == ':' || c > '~') {
			return false
		}
	}
	return true
}
