package fabric

import (
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

func fakeUpstreamAnswer(t *testing.T, req []byte) []byte {
	t.Helper()
	var p dnsmessage.Parser
	h, err := p.Start(req)
	if err != nil {
		return nil
	}
	questions, err := p.AllQuestions()
	if err != nil || len(questions) != 1 {
		return nil
	}
	q := questions[0]
	count := 1
	if q.Name.String() == "big.example.test." {
		count = 120
	}
	var answers []dnsmessage.Resource
	for i := 0; i < count; i++ {
		answers = append(answers, dnsmessage.Resource{
			Header: dnsmessage.ResourceHeader{Name: q.Name, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET, TTL: 60},
			Body:   &dnsmessage.AResource{A: [4]byte{198, 51, 100, byte(i)}},
		})
	}
	out, err := (&dnsmessage.Message{Header: dnsmessage.Header{ID: h.ID, Response: true, RecursionDesired: h.RecursionDesired, RecursionAvailable: true},
		Questions: questions, Answers: answers}).Pack()
	if err != nil {
		t.Error(err)
		return nil
	}
	return out
}

func fakeUpstream(t *testing.T) netip.AddrPort {
	t.Helper()
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	at := netip.MustParseAddrPort(udp.LocalAddr().String())
	tcp, err := net.ListenTCP("tcp4", net.TCPAddrFromAddrPort(at))
	if err != nil {
		udp.Close()
		t.Skipf("no TCP beside the fake upstream's UDP port: %v", err)
	}
	t.Cleanup(func() { udp.Close(); tcp.Close() })
	go func() {
		buf := make([]byte, 65535)
		for {
			n, from, err := udp.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			if resp := fakeUpstreamAnswer(t, buf[:n]); resp != nil {
				_, _ = udp.WriteToUDPAddrPort(resp, from)
			}
		}
	}()
	go func() {
		for {
			c, err := tcp.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				req, err := readTCPMessage(c)
				if err != nil {
					return
				}
				if resp := fakeUpstreamAnswer(t, req); resp != nil {
					_ = writeTCPMessage(c, resp)
				}
			}()
		}
	}()
	return at
}

func closedPort(t *testing.T) netip.AddrPort {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	at := netip.MustParseAddrPort(c.LocalAddr().String())
	c.Close()
	return at
}

func TestNamesOutsideKairoLocalAreForwardedToTheHostsResolvers(t *testing.T) {
	up := fakeUpstream(t)
	s, err := startNameServer(netip.MustParseAddr("127.0.0.1"), 0, "", time.Now, slog.Default(), func() []netip.AddrPort { return []netip.AddrPort{closedPort(t), up} })
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	at := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(s.port())).String()

	got := exchange(t, "udp", at, query(t, 7, "huggingface.example.test.", dnsmessage.TypeA))
	if got.Header.ID != 7 || got.Header.RCode != dnsmessage.RCodeSuccess || len(got.Answers) != 1 {
		t.Fatalf("a public name over UDP: %+v", got)
	}
	big := exchange(t, "udp", at, query(t, 8, "big.example.test.", dnsmessage.TypeA))
	if !big.Header.Truncated || len(big.Answers) != 0 || big.Header.ID != 8 {
		t.Fatalf("an answer too large for UDP: truncated %v, %d answers", big.Header.Truncated, len(big.Answers))
	}
	edns := exchange(t, "udp", at, queryWithEDNS(t, 9, "big.example.test.", 4096))
	if !edns.Header.Truncated {
		t.Fatalf("an answer above %d bytes went out over UDP to a client offering 4096: %d answers", forwardUDPMax, len(edns.Answers))
	}
	full := exchange(t, "tcp", at, query(t, 10, "big.example.test.", dnsmessage.TypeA))
	if full.Header.Truncated || len(full.Answers) != 120 {
		t.Fatalf("the same answer over TCP: truncated %v, %d answers", full.Header.Truncated, len(full.Answers))
	}
	for _, name := range []string{"5.1.168.192.in-addr.arpa.", "9.0.16.172.in-addr.arpa.", "printer.lan.", "router.home.arpa.", "nas.local."} {
		if got := exchange(t, "udp", at, query(t, 11, name, dnsmessage.TypePTR)); got.Header.RCode != dnsmessage.RCodeRefused {
			t.Fatalf("a home-LAN name %s forwarded: %v", name, got.Header.RCode)
		}
	}
}

func TestAForwardThatNoResolverAnswersFailsAndTheServerItselfIsNotAnUpstream(t *testing.T) {
	var self netip.AddrPort
	s, err := startNameServer(netip.MustParseAddr("127.0.0.1"), 0, "", time.Now, slog.Default(), func() []netip.AddrPort { return []netip.AddrPort{self, closedPort(t)} })
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	self = netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(s.port()))
	start := time.Now()
	got := exchange(t, "udp", self.String(), query(t, 3, "example.test.", dnsmessage.TypeA))
	if got.Header.RCode != dnsmessage.RCodeServerFailure {
		t.Fatalf("no resolver answering: %v", got.Header.RCode)
	}
	if time.Since(start) > 3*forwardTimeout {
		t.Fatalf("the failure took %s", time.Since(start))
	}
}

func TestTheHostsResolversAreReadFromResolvConf(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resolv.conf")
	if err := os.WriteFile(path, []byte("search esehehelp.local\nnameserver 192.168.1.1\nnameserver fd00::1\nnameserver 127.0.0.53\noptions edns0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := &hostResolvers{path: path}
	got := r.get()
	if len(got) != 2 || got[0] != netip.MustParseAddrPort("192.168.1.1:53") || got[1] != netip.MustParseAddrPort("127.0.0.53:53") {
		t.Fatalf("resolvers %v", got)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if again := r.get(); len(again) != 2 {
		t.Fatalf("read again within %s: %v", resolversFresh, again)
	}
}

func TestAnUpstreamAnswerToAnotherQuestionIsNotTaken(t *testing.T) {
	req := query(t, 21, "huggingface.example.test.", dnsmessage.TypeA)
	if !answersQuery(req, fakeUpstreamAnswer(t, req)) {
		t.Fatal("the answer to the question asked was not taken")
	}
	other := fakeUpstreamAnswer(t, query(t, 21, "elsewhere.example.test.", dnsmessage.TypeA))
	if answersQuery(req, other) {
		t.Fatal("an answer with the same ID to another name was taken")
	}
	aaaa := fakeUpstreamAnswer(t, query(t, 21, "huggingface.example.test.", dnsmessage.TypeAAAA))
	if answersQuery(req, aaaa) {
		t.Fatal("an answer with the same ID to another type was taken")
	}
}
