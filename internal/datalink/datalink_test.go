package datalink

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kairo/internal/tlsutil"
)

func TestAddressIsTheNodesAloneAndLinkLocal(t *testing.T) {
	a, b := Address("p14s"), Address("pve0")
	if a == b || a != Address("p14s") {
		t.Fatalf("addresses %s %s: one per node id, the same every time", a, b)
	}
	for _, addr := range []netip.Addr{a, b} {
		if !netip.MustParsePrefix("fe80::/64").Contains(addr) || !addr.IsLinkLocalUnicast() {
			t.Fatalf("%s is not a link-local address of fe80::/64", addr)
		}
	}
}

func TestCheckRefusesLinksThatCannotBeSetUp(t *testing.T) {
	for name, links := range map[string][]Link{
		"no peer":      {{Interface: "thunderbolt0"}},
		"no interface": {{Peer: "pve0"}},
		"itself":       {{Peer: "p14s", Interface: "thunderbolt0"}},
		"twice":        {{Peer: "pve0", Interface: "thunderbolt0"}, {Peer: "pve0", Interface: "enp1s0"}},
		"zone":         {{Peer: "pve0", Interface: "eth0%1"}},
		"long":         {{Peer: "pve0", Interface: strings.Repeat("a", maxInterfaceName+1)}},
		"control":      {{Peer: "pve0", Interface: "eth0\n"}},
	} {
		if err := Check("p14s", links); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := Check("p14s", []Link{{Peer: "pve0", Interface: "thunderbolt0"}, {Peer: "pve1", Interface: "thunderbolt0"}}); err != nil {
		t.Fatalf("two peers on one interface: %v", err)
	}
	spaced := Check("p14s", []Link{{Peer: "pve0", Interface: "イーサネット 3"}})
	if windows := runtime.GOOS == "windows"; windows != (spaced == nil) {
		t.Fatalf("an adapter's name with a space and letters beyond ASCII (a Windows name): %v", spaced)
	}
}

type server struct {
	addr     string
	accepted atomic.Int64
	ln       net.Listener
}

// serve answers TLS with a certificate of the test CA for hosts, counting the connections it takes.
func serve(t *testing.T, dir string, hosts ...string) *server {
	t.Helper()
	sub := t.TempDir()
	for _, name := range []string{"ca.pem", "ca-key.pem"} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := tlsutil.IssueServer(sub, hosts); err != nil {
		t.Fatal(err)
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(sub, "server.pem"), filepath.Join(sub, "server-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &server{addr: ln.Addr().String(), ln: ln}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.accepted.Add(1)
			go func() {
				defer conn.Close()
				c := tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{cert}})
				_ = c.Handshake()
				_, _ = c.Read(make([]byte, 1))
			}()
		}
	}()
	return s
}

// took waits for the server's count of connections to reach n: a dial returns before the server has counted it.
func (s *server) took(t *testing.T, n int64) int64 {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for s.accepted.Load() < n && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	return s.accepted.Load()
}

type fixture struct {
	d      *Dialer
	link   *server
	usual  *server
	now    time.Time
	ready  bool
	nextTo atomic.Int64
}

const endpoint = "10.200.0.9:7475"

// newFixture has one link to pve0, whose address on the link is the link server's, and a usual way that leads to another server.
func newFixture(t *testing.T, linkHosts ...string) *fixture {
	t.Helper()
	dir := t.TempDir()
	if err := tlsutil.InitCA(dir); err != nil {
		t.Fatal(err)
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	client, err := tlsutil.ClientConfig(ca)
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{link: serve(t, dir, linkHosts...), usual: serve(t, dir, "10.200.0.9"), now: time.Unix(1000, 0), ready: true}
	f.d = &Dialer{Links: []Link{{Peer: "pve0", Interface: "thunderbolt0"}}, TLS: client, Logger: slog.New(slog.DiscardHandler),
		Now:    func() time.Time { return f.now },
		ready:  func(string) bool { return f.ready },
		target: func(Link, string) string { return f.link.addr },
		Next: func(ctx context.Context, network, _ string) (net.Conn, error) {
			f.nextTo.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, f.usual.addr)
		}}
	return f
}

func (f *fixture) dial(t *testing.T) string {
	t.Helper()
	conn, err := f.d.Dial(context.Background(), "tcp", endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	return conn.RemoteAddr().String()
}

func TestTransfersGoOverTheLinkOnceItsServerShowsTheEndpointsCertificate(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	if got := f.dial(t); got != f.link.addr {
		t.Fatalf("dialed %s, want the link's %s", got, f.link.addr)
	}
	if !f.d.Carries(endpoint) || f.nextTo.Load() != 0 {
		t.Fatalf("carries %v, usual dials %d", f.d.Carries(endpoint), f.nextTo.Load())
	}
	if got := f.dial(t); got != f.link.addr {
		t.Fatalf("second dial went to %s", got)
	}
	if n := f.link.took(t, 3); n != 3 {
		t.Fatalf("the link's server took %d connections, want 3 (one check, two dials)", n)
	}
}

func TestAnotherNodesServerOnTheLinkIsNotUsed(t *testing.T) {
	f := newFixture(t, "10.200.0.7")
	if got := f.dial(t); got != f.usual.addr {
		t.Fatalf("dialed %s, want the usual %s", got, f.usual.addr)
	}
	if f.d.Carries(endpoint) {
		t.Fatal("the endpoint is said to go over a link whose server holds another certificate")
	}
	f.dial(t)
	if n := f.link.took(t, 1); n != 1 {
		t.Fatalf("the link was tried %d times within the retry interval, want 1", n)
	}
	f.now = f.now.Add(retryAfter)
	f.dial(t)
	if n := f.link.took(t, 2); n != 2 {
		t.Fatalf("the link was tried %d times after the retry interval, want 2", n)
	}
}

func TestTransfersGoBackWhenTheLinkStopsAnswering(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	f.dial(t)
	f.link.ln.Close()
	if got := f.dial(t); got != f.usual.addr {
		t.Fatalf("dialed %s after the link's server went, want the usual %s", got, f.usual.addr)
	}
	if f.d.Carries(endpoint) {
		t.Fatal("the endpoint is still said to go over the link")
	}
}

func TestALinkThatIsDownOrAnotherNodesIsNotTried(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	f.ready = false
	if got := f.dial(t); got != f.usual.addr {
		t.Fatalf("dialed %s over a link that is down", got)
	}
	f.ready = true
	f.now = f.now.Add(retryAfter)
	f.d.NodeAt = func(host string) string {
		if host != "10.200.0.9" {
			t.Errorf("asked for the node at %s", host)
		}
		return "pve1"
	}
	if got := f.dial(t); got != f.usual.addr {
		t.Fatalf("dialed %s for an endpoint of a node with no link", got)
	}
	if n := f.link.accepted.Load(); n != 0 {
		t.Fatalf("the link was tried %d times", n)
	}
	f.now = f.now.Add(retryAfter)
	f.d.NodeAt = func(string) string { return "pve0" }
	if got := f.dial(t); got != f.link.addr {
		t.Fatalf("dialed %s for the peer's endpoint, want the link's", got)
	}
}

func TestWhatIsNotATransferEndpointGoesTheUsualWay(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	conn, err := f.d.Dial(context.Background(), "udp", endpoint)
	if err == nil {
		conn.Close()
	}
	if f.link.accepted.Load() != 0 || f.nextTo.Load() != 1 {
		t.Fatalf("a UDP dial: link %d, usual %d", f.link.accepted.Load(), f.nextTo.Load())
	}
}

func TestKeeperTakesTheAddressAndSaysWhatChanged(t *testing.T) {
	lo := ""
	ifaces, _ := net.Interfaces()
	for _, i := range ifaces {
		if i.Flags&net.FlagLoopback != 0 && i.Flags&net.FlagUp != 0 {
			lo = i.Name
		}
	}
	if lo == "" {
		t.Skip("no loopback interface that is up here")
	}
	var logged strings.Builder
	var took []string
	fail := errors.New("no")
	k := &Keeper{Node: "p14s", Links: []Link{{Peer: "pve0", Interface: lo}, {Peer: "pve1", Interface: lo}, {Peer: "pve2", Interface: "kairo-absent0"}},
		Logger: slog.New(slog.NewTextHandler(&logged, nil)),
		take: func(_ context.Context, iface string, addr netip.Addr, up bool) error {
			took = append(took, iface)
			if addr != Address("p14s") || !up {
				t.Errorf("take %s %s up=%v", iface, addr, up)
			}
			return fail
		}}
	k.Once(context.Background())
	k.Once(context.Background())
	if len(took) != 2 || took[0] != lo {
		t.Fatalf("took %v: the loopback once a pass, the absent interface never", took)
	}
	if n := strings.Count(logged.String(), "interface not set up"); n != 1 {
		t.Fatalf("the failure was logged %d times, want once:\n%s", n, logged.String())
	}
	if n := strings.Count(logged.String(), "no such interface now"); n != 1 {
		t.Fatalf("the absent interface was logged %d times, want once:\n%s", n, logged.String())
	}
	fail = nil
	k.Once(context.Background())
	if !strings.Contains(logged.String(), "interface ready") {
		t.Fatalf("the interface was not said ready:\n%s", logged.String())
	}
}
