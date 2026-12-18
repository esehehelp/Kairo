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
	"sync"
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
		"long":         {{Peer: "pve0", Interface: strings.Repeat("a", 257)}},
		"not text":     {{Peer: "pve0", Interface: "eth\xff"}},
		"control":      {{Peer: "pve0", Interface: "eth0\n"}},
	} {
		if err := Check("p14s", links); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := Check("p14s", []Link{{Peer: "pve0", Interface: "thunderbolt0"}, {Peer: "pve1", Interface: "thunderbolt0"}}); err != nil {
		t.Fatalf("two peers on one interface: %v", err)
	}
	windows := runtime.GOOS == "windows"
	for name, c := range map[string]struct {
		iface         string
		here, windows bool
	}{
		"a space and letters beyond ASCII":    {"イーサネット 3", false, true},
		"letters beyond ASCII":                {"débit0", true, true},
		"16 bytes":                            {"thunderbolt-0123", false, true},
		"15 bytes":                            {"thunderbolt-012", true, true},
		"a byte the kernel takes for a space": {"lien-à", false, true},
		"256 characters of 3 bytes each":      {strings.Repeat("回", 256), false, true},
		"257 characters":                      {strings.Repeat("回", 257), false, false},
		"129 characters of 2 units each":      {strings.Repeat("😀", 129), false, false},
	} {
		want := c.here
		if windows {
			want = c.windows
		}
		if err := Check("p14s", []Link{{Peer: "pve0", Interface: c.iface}}); want != (err == nil) {
			t.Errorf("%s (%q): accepted=%v, want %v: %v", name, c.iface, err == nil, want, err)
		}
	}
}

func TestAnIndexThatIsAnotherInterfacesNameIsNotAZone(t *testing.T) {
	all := []net.Interface{{Index: 3, Name: "eth0"}, {Index: 7, Name: "thunderbolt0"}, {Index: 9, Name: "9"}, {Index: 12, Name: "7"}}
	if zone, err := zoneOf(all, "eth0"); err != nil || zone != "3" {
		t.Fatalf("eth0: zone %q %v, want its index", zone, err)
	}
	if zone, err := zoneOf(all, "9"); err != nil || zone != "9" {
		t.Fatalf("an interface named as its own index: zone %q %v", zone, err)
	}
	if zone, err := zoneOf(all, "thunderbolt0"); err == nil {
		t.Fatalf("thunderbolt0 has index 7 and another interface is named 7: zone %q", zone)
	}
	if _, err := zoneOf(all, "absent0"); err == nil {
		t.Fatal("an interface that is not there has a zone")
	}
}

type server struct {
	addr     string
	accepted atomic.Int64
	ln       net.Listener
}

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
	dir    string
	link   *server
	usual  *server
	now    time.Time
	ready  bool
	nextTo atomic.Int64
}

const endpoint = "10.200.0.9:7475"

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
	f := &fixture{dir: dir, link: serve(t, dir, linkHosts...), usual: serve(t, dir, "10.200.0.9"), now: time.Unix(1000, 0), ready: true}
	f.d = &Dialer{Links: []Link{{Peer: "pve0", Interface: "thunderbolt0"}}, TLS: client, Logger: slog.New(slog.DiscardHandler),
		Now:    func() time.Time { return f.now },
		ready:  func(string) bool { return f.ready },
		target: func(Link, string) (string, bool) { return f.link.addr, true },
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
	got := conn.RemoteAddr().String()
	if over := Over(tls.Client(conn, &tls.Config{})); over != (got != f.usual.addr) {
		t.Fatalf("a connection to %s is said over a link: %v", got, over)
	}
	return got
}

func (f *fixture) carries() bool {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	return f.d.paths[endpoint].link >= 0
}

func TestTransfersGoOverTheLinkOnceItsServerShowsTheEndpointsCertificate(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	if got := f.dial(t); got != f.link.addr {
		t.Fatalf("dialed %s, want the link's %s", got, f.link.addr)
	}
	if !f.carries() || f.nextTo.Load() != 0 {
		t.Fatalf("carries %v, usual dials %d", f.carries(), f.nextTo.Load())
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
	if f.carries() {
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
	if f.carries() {
		t.Fatal("the endpoint is still said to go over the link")
	}
}

func TestALinkIsProvenAgainAfterAWhile(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	f.dial(t)
	f.now = f.now.Add(proofLasts)
	if got := f.dial(t); got != f.link.addr {
		t.Fatalf("dialed %s once the proof was old, want the link's %s", got, f.link.addr)
	}
	if n := f.link.took(t, 4); n != 4 {
		t.Fatalf("the link's server took %d connections, want 4 (a check and a dial, twice)", n)
	}
	other := serve(t, f.dir, "10.200.0.7")
	f.d.target = func(Link, string) (string, bool) { return other.addr, true }
	if got := f.dial(t); got != other.addr {
		t.Fatalf("dialed %s while the proof holds, want the link's %s", got, other.addr)
	}
	f.now = f.now.Add(proofLasts)
	if got := f.dial(t); got != f.usual.addr {
		t.Fatalf("dialed %s once the link's server showed another node's certificate, want the usual %s", got, f.usual.addr)
	}
	if f.carries() {
		t.Fatal("the endpoint is still said to go over the link")
	}
	if n := other.took(t, 2); n != 2 {
		t.Fatalf("the other server took %d connections, want 2 (a dial, then the check it failed)", n)
	}
}

func TestALinkIsLeftAtOnceWhenItsPeerNoLongerHoldsTheEndpoint(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	node := "pve0"
	f.d.NodeAt = func(string) string { return node }
	if got := f.dial(t); got != f.link.addr {
		t.Fatalf("dialed %s, want the link's %s", got, f.link.addr)
	}
	node = "pve1"
	if got := f.dial(t); got != f.usual.addr {
		t.Fatalf("dialed %s for an endpoint that is now another node's, want the usual %s", got, f.usual.addr)
	}
	if n := f.link.took(t, 2); n != 2 || f.carries() {
		t.Fatalf("the link's server took %d connections (want 2, none for the node it is not), carries %v", n, f.carries())
	}
}

func TestLinksOfAnUnknownNodeAreTriedAtOnce(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	f.d.Links = nil
	for _, peer := range []string{"pve1", "pve2", "pve3", "pve4", "pve5", "pve6", "pve7", "pve0"} {
		f.d.Links = append(f.d.Links, Link{Peer: peer, Interface: "thunderbolt0"})
	}
	answers := true
	f.d.target = func(l Link, _ string) (string, bool) {
		if l.Peer == "pve0" && answers {
			return f.link.addr, true
		}
		return silent.Addr().String(), true
	}
	start := time.Now()
	if got := f.dial(t); got != f.link.addr {
		t.Fatalf("dialed %s, want the one link whose server holds the certificate", got)
	}
	if took := time.Since(start); took > probeTimeout {
		t.Fatalf("the link that answers was found in %s, behind those that do not", took)
	}
	answers = false
	f.now = f.now.Add(proofLasts)
	start = time.Now()
	if got := f.dial(t); got != f.usual.addr {
		t.Fatalf("dialed %s with no link answering, want the usual %s", got, f.usual.addr)
	}
	if took := time.Since(start); took > 3*probeTimeout {
		t.Fatalf("8 links that do not answer held the dial for %s, want about %s in all", took, probeTimeout)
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
	var took, prepared []string
	fail := errors.New("no")
	k := &Keeper{Node: "p14s", Links: []Link{{Peer: "pve0", Interface: lo}, {Peer: "pve1", Interface: lo}, {Peer: "pve2", Interface: "kairo-absent0"}},
		Logger: slog.New(slog.NewTextHandler(&logged, nil)),
		prepare: func(iface string) error {
			prepared = append(prepared, iface)
			return nil
		},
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
	if len(prepared) != 2 || prepared[0] != lo {
		t.Fatalf("prepared %v: the loopback once a pass, before its address is taken", prepared)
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

func TestDialsWhileALinkIsProvenAgainWaitForOneProof(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	f.dial(t)
	f.now = f.now.Add(proofLasts)
	got := make(chan string, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := f.d.Dial(context.Background(), "tcp", endpoint)
			if err != nil {
				got <- err.Error()
				return
			}
			got <- conn.RemoteAddr().String()
			conn.Close()
		}()
	}
	wg.Wait()
	close(got)
	for addr := range got {
		if addr != f.link.addr {
			t.Fatalf("a dial while the link was proven again went to %s, not the link's %s", addr, f.link.addr)
		}
	}
	f.link.took(t, 11)
	time.Sleep(100 * time.Millisecond)
	if n := f.link.accepted.Load(); n != 11 {
		t.Fatalf("the link's server took %d connections, want 11 (a proof and a dial, then one proof again and eight dials)", n)
	}
}

func TestDialsGoTheUsualWayTogetherOnceAProofFails(t *testing.T) {
	f := newFixture(t, "10.200.0.7")
	release := make(chan struct{})
	var entered atomic.Int64
	f.d.Next = func(ctx context.Context, network, _ string) (net.Conn, error) {
		entered.Add(1)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return (&net.Dialer{}).DialContext(ctx, network, f.usual.addr)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if conn, err := f.d.Dial(context.Background(), "tcp", endpoint); err == nil {
				conn.Close()
			}
		}()
	}
	for deadline := time.Now().Add(3 * time.Second); entered.Load() < 4 && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
	}
	n := entered.Load()
	close(release)
	wg.Wait()
	if n != 4 {
		t.Fatalf("%d of 4 dials went the usual way while the first was still dialing it, want all 4 at once", n)
	}
	if got := f.link.accepted.Load(); got != 1 {
		t.Fatalf("the link was proven %d times, want once", got)
	}
}

func TestAFailedDialOverALinkLeavesANewerProofAlone(t *testing.T) {
	f := newFixture(t, "10.200.0.9")
	f.d.set(endpoint, 0)
	old := f.d.paths[endpoint]
	f.now = f.now.Add(time.Second)
	f.d.set(endpoint, 0)
	f.d.setIf(endpoint, old, -1)
	if !f.carries() {
		t.Fatal("a dial that failed on an older proof undid a newer one")
	}
	f.d.setIf(endpoint, f.d.paths[endpoint], -1)
	if f.carries() {
		t.Fatal("a dial that failed on the current proof did not undo it")
	}
}

func TestAnInterfaceMadeAgainUnderTheSameNameIsSaidReadyAgain(t *testing.T) {
	lo := ""
	if all, err := net.Interfaces(); err == nil {
		for _, i := range all {
			if i.Flags&net.FlagLoopback != 0 && i.Flags&net.FlagUp != 0 && i.Flags&net.FlagRunning != 0 {
				lo = i.Name
			}
		}
	}
	if lo == "" {
		t.Skip("no loopback interface that is up here")
	}
	var logged strings.Builder
	index := 19
	k := &Keeper{Node: "p14s", Links: []Link{{Peer: "windows-host-1", Interface: lo}}, Logger: slog.New(slog.NewTextHandler(&logged, nil)),
		prepare: func(string) error { return nil },
		take:    func(context.Context, string, netip.Addr, bool) error { return nil },
		indexOf: func(string) int { return index }}
	k.Once(context.Background())
	k.Once(context.Background())
	if n := strings.Count(logged.String(), "interface ready"); n != 1 {
		t.Fatalf("said ready %d times for one interface, want once:\n%s", n, logged.String())
	}
	index = 68
	k.Once(context.Background())
	if n := strings.Count(logged.String(), "interface ready"); n != 2 || !strings.Contains(logged.String(), "index=68") {
		t.Fatalf("an interface made again (index 68) was not said ready again:\n%s", logged.String())
	}
}
