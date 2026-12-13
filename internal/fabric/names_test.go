package fabric

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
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

func TestANameUnderKairoLocalIsAnsweredFromTheTableAndOthersAreForwarded(t *testing.T) {
	var forwarded [][]byte
	forward := func(req []byte) ([]byte, error) {
		forwarded = append(forwarded, req)
		h := dnsmessage.Header{ID: parsed(t, req).Header.ID, Response: true, RCode: dnsmessage.RCodeSuccess}
		return (&dnsmessage.Message{Header: h, Questions: parsed(t, req).Questions}).Pack()
	}
	got := parsed(t, answerQuery(query(t, 7, "Chat.P1.kairo.local.", dnsmessage.TypeA), testTable, forward))
	if got.Header.ID != 7 || !got.Header.Response || !got.Header.Authoritative || got.Header.RCode != dnsmessage.RCodeSuccess || !slices.Equal(addressesOf(got), []string{"10.210.0.3", "10.210.0.5"}) {
		t.Fatalf("a name in the table: %+v", got)
	}
	if got := parsed(t, answerQuery(query(t, 8, "chat.p2.kairo.local.", dnsmessage.TypeAAAA), testTable, forward)); got.Header.RCode != dnsmessage.RCodeSuccess || len(got.Answers) != 0 {
		t.Fatalf("an AAAA query for a name in the table: %+v", got)
	}
	if got := parsed(t, answerQuery(query(t, 9, "gone.p1.kairo.local.", dnsmessage.TypeA), testTable, forward)); got.Header.RCode != dnsmessage.RCodeNameError || len(got.Answers) != 0 {
		t.Fatalf("a name under kairo.local not in the table: %+v", got)
	}
	if len(forwarded) != 0 {
		t.Fatalf("a name under kairo.local forwarded: %d", len(forwarded))
	}
	if got := parsed(t, answerQuery(query(t, 10, "example.org.", dnsmessage.TypeA), testTable, forward)); got.Header.ID != 10 || len(forwarded) != 1 {
		t.Fatalf("another name not forwarded: %+v %d", got, len(forwarded))
	}
	failing := func([]byte) ([]byte, error) { return nil, errors.New("no resolver") }
	if got := parsed(t, answerQuery(query(t, 11, "example.org.", dnsmessage.TypeA), testTable, failing)); got.Header.RCode != dnsmessage.RCodeServerFailure {
		t.Fatalf("a forward that failed: %+v", got)
	}
}

func TestANameInTheTableIsAnsweredOverMDNS(t *testing.T) {
	asked := query(t, 0, "chat.p2.kairo.local.", dnsmessage.TypeA)
	got := parsed(t, answerMDNS(asked, testTable, false))
	if got.Header.ID != 0 || !got.Header.Response || !got.Header.Authoritative || len(got.Questions) != 0 || !slices.Equal(addressesOf(got), []string{"10.210.0.4"}) {
		t.Fatalf("an mDNS answer: %+v", got)
	}
	if got.Answers[0].Header.Class != dnsmessage.ClassINET|dnsmessage.Class(1<<15) || got.Answers[0].Header.TTL != mdnsTTL {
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

func fakeUpstream(t *testing.T, answer netip.Addr) string {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	go func() {
		buf := make([]byte, 1500)
		for {
			n, from, err := conn.ReadFrom(buf)
			if err != nil {
				return
			}
			req := parsed(t, buf[:n])
			resp := dnsmessage.Message{Header: dnsmessage.Header{ID: req.Header.ID, Response: true, RCode: dnsmessage.RCodeNameError}, Questions: req.Questions}
			if q := req.Questions[0]; strings.EqualFold(q.Name.String(), "example.org.") && q.Type == dnsmessage.TypeA {
				resp.Header.RCode = dnsmessage.RCodeSuccess
				resp.Answers = aRecords(q.Name, []netip.Addr{answer}, dnsmessage.ClassINET, 60)
			}
			out, _ := resp.Pack()
			_, _ = conn.WriteTo(out, from)
		}
	}()
	return conn.LocalAddr().String()
}

func resolverAt(address string, network string) *net.Resolver {
	return &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, address)
	}}
}

func TestTheNameServerAnswersOverUDPAndTCPAndForwardsTheRest(t *testing.T) {
	upstream := fakeUpstream(t, netip.MustParseAddr("192.0.2.80"))
	s, err := startNameServer(netip.MustParseAddr("127.0.0.1"), 0, "", []string{upstream}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	s.set(testTable)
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
	}
	if got, err := resolverAt(at, "udp").LookupHost(ctx, "example.org."); err != nil || !slices.Contains(got, "192.0.2.80") {
		t.Fatalf("a name forwarded: %v %v", got, err)
	}
	s.set(tableOf(nil))
	if _, err := resolverAt(at, "udp").LookupHost(ctx, "chat.p2.kairo.local."); err == nil {
		t.Fatal("a name answered once it left the table")
	}
}

func TestTheHostsResolversAreForwardedToButNotTheNameServerItself(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resolv.conf")
	if err := os.WriteFile(path, []byte("# x\nsearch lan\nnameserver 10.210.0.1\nnameserver 192.0.2.53\nnameserver fd00::53\noptions edns0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := hostResolvers(path, netip.MustParseAddr("10.210.0.1")); !slices.Equal(got, []string{"192.0.2.53:53", "[fd00::53]:53"}) {
		t.Fatalf("resolvers %v", got)
	}
}

func TestTheNamesOfTheServiceSegmentAreAnsweredOnTheHostsAddressThere(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "fabric.key")
	resolv := filepath.Join(t.TempDir(), "resolv.conf")
	if err := os.WriteFile(resolv, []byte("nameserver 192.0.2.53\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	probe, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := probe.LocalAddr().(*net.UDPAddr).Port
	probe.Close()
	seg := store.FabricSegment{VNI: 10000, Subnet: "127.0.0.0/8", MTU: 1370, Purpose: "service", HostAddress: "127.0.0.1/8", Names: map[string][]string{"chat.p1.kairo.local": {"10.210.0.3"}}}
	view := store.FabricView{Address: "10.66.0.4", Prefix: "10.66.0.0/16", Peers: []store.FabricNode{},
		Routing: &store.FabricRouting{ASN: 4200000000, VXLANPort: 4790}, Segments: []store.FabricSegment{seg}}
	link := &hostedLink{fakeLink: fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}}
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: keyFile, link: link, Routing: true, NodeID: "w", RouterName: "kairo-frr", Names: "tf",
		NamesPort: port, ResolvConf: resolv,
		Sync: func(context.Context, store.FabricSelf) (store.FabricView, error) { return view, nil }}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	defer m.serveNames(nil)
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
	view.Segments = nil
	if err := m.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if m.ServesNames("127.0.0.1") {
		t.Fatal("names answered on a segment the node left")
	}
}

type hostedLink struct {
	fakeLink
	guarded []hostBridge
}

func (h *hostedLink) hostOnSegment(context.Context, string, store.FabricSegment) error { return nil }

func (h *hostedLink) guardIngress(_ context.Context, _, _, _ string, _ int, _ []netip.AddrPort, hostBridges []hostBridge) error {
	h.guarded = hostBridges
	return nil
}
