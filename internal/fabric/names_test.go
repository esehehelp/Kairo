package fabric

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"

	"kairo/internal/store"
)

func query(t *testing.T, id uint16, name string, typ dnsmessage.Type) []byte {
	t.Helper()
	msg := dnsmessage.Message{Header: dnsmessage.Header{ID: id, RecursionDesired: true},
		Questions: []dnsmessage.Question{{Name: dnsmessage.MustNewName(name), Type: typ, Class: dnsmessage.ClassINET}}}
	out, err := msg.Pack()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func queryWithEDNS(t *testing.T, id uint16, name string, size uint16) []byte {
	t.Helper()
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: id, RecursionDesired: true})
	if err := b.StartQuestions(); err != nil {
		t.Fatal(err)
	}
	if err := b.Question(dnsmessage.Question{Name: dnsmessage.MustNewName(name), Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET}); err != nil {
		t.Fatal(err)
	}
	if err := b.StartAdditionals(); err != nil {
		t.Fatal(err)
	}
	var opt dnsmessage.ResourceHeader
	if err := opt.SetEDNS0(int(size), dnsmessage.RCodeSuccess, false); err != nil {
		t.Fatal(err)
	}
	if err := b.OPTResource(opt, dnsmessage.OPTResource{}); err != nil {
		t.Fatal(err)
	}
	out, err := b.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func parsed(t *testing.T, raw []byte) dnsmessage.Message {
	t.Helper()
	var msg dnsmessage.Message
	if err := msg.Unpack(raw); err != nil {
		t.Fatalf("unpack %x: %v", raw, err)
	}
	return msg
}

func addressesOf(msg dnsmessage.Message) []string {
	var out []string
	for _, a := range msg.Answers {
		if r, ok := a.Body.(*dnsmessage.AResource); ok {
			out = append(out, netip.AddrFrom4(r.A).String())
		}
	}
	return out
}

var testTable = tableOf(map[string][]string{"chat.p1.kairo.local": {"10.210.0.3", "10.210.0.5"}, "chat.p2.kairo.local": {"10.210.0.4"}})

func TestANameUnderKairoLocalIsAnsweredFromTheTableAndOthersAreRefused(t *testing.T) {
	got := parsed(t, answerQuery(query(t, 7, "Chat.P1.kairo.local.", dnsmessage.TypeA), testTable, true, true))
	if got.Header.ID != 7 || !got.Header.Response || !got.Header.Authoritative || got.Header.RCode != dnsmessage.RCodeSuccess || !slices.Equal(addressesOf(got), []string{"10.210.0.3", "10.210.0.5"}) {
		t.Fatalf("a name in the table: %+v", got)
	}
	if got.Answers[0].Header.TTL != nameTTL {
		t.Fatalf("ttl %d", got.Answers[0].Header.TTL)
	}
	if got := parsed(t, answerQuery(query(t, 8, "chat.p2.kairo.local.", dnsmessage.TypeAAAA), testTable, true, true)); got.Header.RCode != dnsmessage.RCodeSuccess || len(got.Answers) != 0 {
		t.Fatalf("an AAAA query for a name in the table: %+v", got)
	}
	if got := parsed(t, answerQuery(query(t, 9, "gone.p1.kairo.local.", dnsmessage.TypeA), testTable, true, true)); got.Header.RCode != dnsmessage.RCodeNameError || !got.Header.Authoritative || len(got.Answers) != 0 {
		t.Fatalf("a name under kairo.local not in the table: %+v", got)
	}
	for _, name := range []string{"example.org.", "pypi.org.", "printer.lan."} {
		got := parsed(t, answerQuery(query(t, 10, name, dnsmessage.TypeA), testTable, true, true))
		if got.Header.ID != 10 || got.Header.RCode != dnsmessage.RCodeRefused || got.Header.Authoritative || got.Header.RecursionAvailable || len(got.Answers) != 0 || len(got.Questions) != 1 {
			t.Fatalf("%s is not refused, for the container's next nameserver to answer: %+v", name, got)
		}
	}
}

func TestNoNameIsAnsweredFromATableNotFresh(t *testing.T) {
	for _, name := range []string{"chat.p1.kairo.local.", "gone.p1.kairo.local."} {
		if got := parsed(t, answerQuery(query(t, 1, name, dnsmessage.TypeA), testTable, false, true)); got.Header.RCode != dnsmessage.RCodeRefused || len(got.Answers) != 0 {
			t.Fatalf("%s from a stale table: %+v", name, got)
		}
	}
}

func TestAnAnswerTooLargeForUDPIsTruncated(t *testing.T) {
	var many []string
	for i := range 60 {
		many = append(many, fmt.Sprintf("10.210.1.%d", i+1))
	}
	big := tableOf(map[string][]string{"wide.p1.kairo.local": many})
	plain := parsed(t, answerQuery(query(t, 3, "wide.p1.kairo.local.", dnsmessage.TypeA), big, true, true))
	if !plain.Header.Truncated || len(plain.Answers) != 0 || plain.Header.RCode != dnsmessage.RCodeSuccess {
		t.Fatalf("over 512 bytes without EDNS: tc=%v answers=%d", plain.Header.Truncated, len(plain.Answers))
	}
	if got := parsed(t, answerQuery(queryWithEDNS(t, 4, "wide.p1.kairo.local.", 4096), big, true, true)); got.Header.Truncated || len(got.Answers) != 60 {
		t.Fatalf("within the client's EDNS size: tc=%v answers=%d", got.Header.Truncated, len(got.Answers))
	}
	if got := parsed(t, answerQuery(query(t, 5, "wide.p1.kairo.local.", dnsmessage.TypeA), big, true, false)); got.Header.Truncated || len(got.Answers) != 60 {
		t.Fatalf("over TCP: tc=%v answers=%d", got.Header.Truncated, len(got.Answers))
	}
}

func TestANameInTheTableIsAnsweredOverMDNS(t *testing.T) {
	asked := query(t, 0, "chat.p2.kairo.local.", dnsmessage.TypeA)
	got := parsed(t, answerMDNS(asked, testTable, false))
	if got.Header.ID != 0 || !got.Header.Response || !got.Header.Authoritative || len(got.Questions) != 0 || !slices.Equal(addressesOf(got), []string{"10.210.0.4"}) {
		t.Fatalf("an mDNS answer: %+v", got)
	}
	if got.Answers[0].Header.Class != dnsmessage.ClassINET|dnsmessage.Class(1<<15) || got.Answers[0].Header.TTL != nameTTL {
		t.Fatalf("an mDNS answer's record: %+v", got.Answers[0].Header)
	}
	legacy := parsed(t, answerMDNS(query(t, 42, "chat.p2.kairo.local.", dnsmessage.TypeA), testTable, true))
	if legacy.Header.ID != 42 || len(legacy.Questions) != 1 || legacy.Answers[0].Header.Class != dnsmessage.ClassINET {
		t.Fatalf("an answer to a one-shot query: %+v", legacy)
	}
	for _, name := range []string{"gone.p1.kairo.local.", "printer.local."} {
		if resp := answerMDNS(query(t, 0, name, dnsmessage.TypeA), testTable, false); resp != nil {
			t.Fatalf("%s answered over mDNS: %x", name, resp)
		}
	}
}

type testClock struct{ at atomic.Int64 }

func newTestClock() *testClock {
	c := &testClock{}
	c.at.Store(time.Date(2026, 12, 14, 3, 0, 0, 0, time.UTC).UnixNano())
	return c
}

func (c *testClock) now() time.Time { return time.Unix(0, c.at.Load()).UTC() }

func (c *testClock) add(d time.Duration) { c.at.Add(int64(d)) }

func resolverAt(address string, network string) *net.Resolver {
	return &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, address)
	}}
}

func exchange(t *testing.T, network, at string, req []byte) dnsmessage.Message {
	t.Helper()
	c, err := net.DialTimeout(network, at, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	if network == "tcp" {
		if err := writeTCPMessage(c, req); err != nil {
			t.Fatal(err)
		}
		resp, err := readTCPMessage(c)
		if err != nil {
			t.Fatal(err)
		}
		return parsed(t, resp)
	}
	if _, err := c.Write(req); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 65535)
	n, err := c.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	return parsed(t, buf[:n])
}

func TestTheNameServerAnswersOverUDPAndTCPWhileItsTableIsFresh(t *testing.T) {
	clock := newTestClock()
	s, err := startNameServer(netip.MustParseAddr("127.0.0.1"), 0, "", clock.now, slog.Default(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	s.set(testTable, clock.now().Add(namesFresh))
	at := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(s.port())).String()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, network := range []string{"udp", "tcp"} {
		r := resolverAt(at, network)
		got, err := r.LookupHost(ctx, "chat.p2.kairo.local.")
		if err != nil || !slices.Equal(got, []string{"10.210.0.4"}) {
			t.Fatalf("%s: chat.p2.kairo.local %v %v", network, got, err)
		}
		var dnsErr *net.DNSError
		if _, err := r.LookupHost(ctx, "gone.p2.kairo.local."); !errors.As(err, &dnsErr) || !dnsErr.IsNotFound {
			t.Fatalf("%s: a name not in the table: %v", network, err)
		}
		if got := exchange(t, network, at, query(t, 21, "pypi.org.", dnsmessage.TypeA)); got.Header.RCode != dnsmessage.RCodeRefused {
			t.Fatalf("%s: another name: %+v", network, got.Header)
		}
	}
	clock.add(namesFresh)
	if got := exchange(t, "udp", at, query(t, 22, "chat.p2.kairo.local.", dnsmessage.TypeA)); got.Header.RCode != dnsmessage.RCodeRefused || len(got.Answers) != 0 {
		t.Fatalf("answered from a table no sync renewed: %+v", got.Header)
	}
	s.set(tableOf(nil), clock.now().Add(namesFresh))
	if got := exchange(t, "udp", at, query(t, 23, "chat.p2.kairo.local.", dnsmessage.TypeA)); got.Header.RCode != dnsmessage.RCodeNameError {
		t.Fatalf("a name once it left the table: %+v", got.Header)
	}
}

func TestStoppingTheNameServerEndsItsOpenTCPConnections(t *testing.T) {
	s, err := startNameServer(netip.MustParseAddr("127.0.0.1"), 0, "", time.Now, slog.Default(), nil)
	if err != nil {
		t.Fatal(err)
	}
	c, err := net.Dial("tcp", netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(s.port())).String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := writeTCPMessage(c, query(t, 1, "chat.p1.kairo.local.", dnsmessage.TypeA)); err != nil {
		t.Fatal(err)
	}
	if _, err := readTCPMessage(c); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() {
		s.close()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("stopping waited on an open connection")
	}
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) && !isReset(err) {
		t.Fatalf("the open connection after the stop: %v", err)
	}
}

func isReset(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && !op.Timeout()
}

type hostedLink struct {
	fakeLink
	guarded []hostBridge
	fail    error
}

func (h *hostedLink) ensureSegment(ctx context.Context, names string, seg store.FabricSegment, local string, port int) error {
	if h.fail != nil {
		return h.fail
	}
	return h.fakeLink.ensureSegment(ctx, names, seg, local, port)
}

func (h *hostedLink) hostOnSegment(context.Context, string, store.FabricSegment) error { return nil }

func (h *hostedLink) guardIngress(_ context.Context, _, _, _ string, _ int, _ []netip.AddrPort, hostBridges []hostBridge) error {
	h.guarded = hostBridges
	return nil
}

func namesManager(t *testing.T, port int, view *store.FabricView, link *hostedLink, clock *testClock) *Manager {
	t.Helper()
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), link: link, Routing: true, NodeID: "w", RouterName: "kairo-frr", Names: "tf",
		NamesPort: port, Now: clock.now,
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return *view, nil }}
	t.Cleanup(func() {
		m.segMu.Lock()
		m.serveNames(nil)
		m.segMu.Unlock()
	})
	return m
}

func freePort(t *testing.T) int {
	t.Helper()
	udp, tcp, err := listenDNS(netip.MustParseAddr("127.0.0.1"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	defer tcp.Close()
	return udp.LocalAddr().(*net.UDPAddr).Port
}

func serviceView(names map[string][]string) store.FabricView {
	seg := store.FabricSegment{VNI: 10000, Subnet: "127.0.0.0/8", MTU: 1370, Purpose: "service", HostAddress: "127.0.0.1/8", Names: names}
	return store.FabricView{Address: "10.66.0.4", Prefix: "10.66.0.0/16", Peers: []store.FabricNode{},
		Routing: &store.FabricRouting{ASN: 4200000000, VXLANPort: 4790}, Segments: []store.FabricSegment{seg}}
}

func TestTheNamesOfTheServiceSegmentAreAnsweredOnTheHostsAddressThere(t *testing.T) {
	port := freePort(t)
	view := serviceView(map[string][]string{"chat.p1.kairo.local": {"10.210.0.3"}})
	link := &hostedLink{fakeLink: fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}}
	clock := newTestClock()
	m := namesManager(t, port, &view, link, clock)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if !m.ServesNames("127.0.0.1") || m.ServesNames("127.0.0.2") {
		t.Fatal("not said to answer names on the host's address on the service segment")
	}
	if got := link.guarded; len(got) != 1 || got[0].names != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("the ingress guard is told %+v", got)
	}
	at := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(port)).String()
	if got, err := resolverAt(at, "udp").LookupHost(ctx, "chat.p1.kairo.local."); err != nil || !slices.Equal(got, []string{"10.210.0.3"}) {
		t.Fatalf("chat.p1.kairo.local %v %v", got, err)
	}
	view.Segments[0].Names = map[string][]string{"chat.p1.kairo.local": {"10.210.0.9"}}
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := resolverAt(at, "udp").LookupHost(ctx, "chat.p1.kairo.local."); err != nil || !slices.Equal(got, []string{"10.210.0.9"}) {
		t.Fatalf("chat.p1.kairo.local after the next sync %v %v", got, err)
	}
	clock.add(namesFresh)
	if got := exchange(t, "udp", at, query(t, 5, "chat.p1.kairo.local.", dnsmessage.TypeA)); got.Header.RCode != dnsmessage.RCodeRefused {
		t.Fatalf("answered with no sync for %s: %+v", namesFresh, got.Header)
	}
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	link.fail = errors.New("bridge busy")
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if !m.ServesNames("127.0.0.1") {
		t.Fatal("a working name server stopped by a sync whose segment could not be set up")
	}
	if got := link.guarded; len(got) != 1 || got[0].names != netip.MustParseAddr("127.0.0.1") {
		t.Fatalf("the ingress guard is told %+v after the failed set-up", got)
	}
	if got, err := resolverAt(at, "udp").LookupHost(ctx, "chat.p1.kairo.local."); err != nil || !slices.Equal(got, []string{"10.210.0.9"}) {
		t.Fatalf("chat.p1.kairo.local after the failed set-up %v %v", got, err)
	}
	link.fail = nil
	view.Segments = nil
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if m.ServesNames("127.0.0.1") {
		t.Fatal("names answered on a segment the node left")
	}
}

func TestARestoredViewAnswersNoNameUntilTheDaemonIsHeard(t *testing.T) {
	port := freePort(t)
	view := serviceView(map[string][]string{"chat.p1.kairo.local": {"10.210.0.3"}})
	link := &hostedLink{fakeLink: fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}}
	clock := newTestClock()
	m := namesManager(t, port, &view, link, clock)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	m.segMu.Lock()
	m.serveNames(nil)
	m.segMu.Unlock()
	restarted := namesManager(t, port, &view, link, clock)
	restarted.KeyFile = m.KeyFile
	if err := restarted.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	at := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(port)).String()
	if !restarted.ServesNames("127.0.0.1") {
		t.Fatal("the restored view's segment has no name server")
	}
	if got := exchange(t, "udp", at, query(t, 6, "chat.p1.kairo.local.", dnsmessage.TypeA)); got.Header.RCode != dnsmessage.RCodeRefused {
		t.Fatalf("answered from a view read back from disk: %+v", got.Header)
	}
	if err := restarted.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if got := exchange(t, "udp", at, query(t, 7, "chat.p1.kairo.local.", dnsmessage.TypeA)); got.Header.RCode != dnsmessage.RCodeSuccess || len(got.Answers) != 1 {
		t.Fatalf("not answered once the daemon was heard: %+v", got.Header)
	}
}

func TestTheIngressGuardIsOpenedOnlyForANameServerThatListens(t *testing.T) {
	taken, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	view := serviceView(map[string][]string{"chat.p1.kairo.local": {"10.210.0.3"}})
	link := &hostedLink{fakeLink: fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}}
	clock := newTestClock()
	m := namesManager(t, taken.LocalAddr().(*net.UDPAddr).Port, &view, link, clock)
	if err := m.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if m.ServesNames("127.0.0.1") {
		t.Fatal("said to answer names where its port is taken")
	}
	if got := link.guarded; len(got) != 1 || got[0].name != "tfb10000" || got[0].names.IsValid() {
		t.Fatalf("the ingress guard is told %+v", got)
	}
}
