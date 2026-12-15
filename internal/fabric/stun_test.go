package fabric

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

func stunServer(t *testing.T, shift int, xor bool) string {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	go func() {
		buf := make([]byte, 1500)
		for {
			n, from, err := c.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if n < 20 {
				continue
			}
			port, ip := uint16(from.Port+shift), from.IP.To4()
			kind := uint16(0x0001)
			value := []byte{0, 1, byte(port >> 8), byte(port), ip[0], ip[1], ip[2], ip[3]}
			if xor {
				kind = 0x0020
				port ^= 0x2112
				value = []byte{0, 1, byte(port >> 8), byte(port), ip[0] ^ 0x21, ip[1] ^ 0x12, ip[2] ^ 0xA4, ip[3] ^ 0x42}
			}
			out := make([]byte, 20, 48)
			binary.BigEndian.PutUint16(out, 0x0101)
			copy(out[4:], buf[4:20])
			out = append(out, 0x80, 0x22, 0, 3, 'k', 'a', 'i', 0)
			out = binary.BigEndian.AppendUint16(out, kind)
			out = binary.BigEndian.AppendUint16(out, 8)
			out = append(out, value...)
			binary.BigEndian.PutUint16(out[2:], uint16(len(out)-20))
			c.WriteToUDP(out, from)
		}
	}()
	return c.LocalAddr().String()
}

func init() {
	stunListen = func(_ context.Context, port int) (*net.UDPConn, error) {
		return net.ListenUDP("udp4", &net.UDPAddr{Port: port})
	}
}

func TestANodeLearnsItsMappedAddressWhenTwoServersAgree(t *testing.T) {
	silent, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	mapped, err := stunMapped(context.Background(), 0, []string{stunServer(t, 0, true), silent.LocalAddr().String(), stunServer(t, 0, false)})
	if err != nil {
		t.Fatal(err)
	}
	if len(mapped) != 1 {
		t.Fatalf("mapped %v", mapped)
	}
	if ap, err := netip.ParseAddrPort(mapped[0]); err != nil || ap.Addr() != netip.MustParseAddr("127.0.0.1") || ap.Port() == 0 {
		t.Fatalf("mapped %v (%v)", mapped, err)
	}
}

func TestAMappingPerDestinationIsNotGivenOut(t *testing.T) {
	_, err := stunMapped(context.Background(), 0, []string{stunServer(t, 0, true), stunServer(t, 1, true)})
	if !errors.Is(err, errMappedPerDestination) {
		t.Fatalf("two servers that see different ports: %v", err)
	}
	if _, err := stunMapped(context.Background(), 0, []string{stunServer(t, 0, true)}); err == nil || errors.Is(err, errMappedPerDestination) {
		t.Fatalf("one server alone cannot tell how the NAT maps: %v", err)
	}
}

func TestTheProbeLeavesFromTheListenPort(t *testing.T) {
	rules := stunRules("kf", 51820)
	for _, want := range []string{"table ip kfstun", "delete table ip kfstun", "hook postrouting", "udp sport 58820 snat to :51820"} {
		if !strings.Contains(rules, want) {
			t.Fatalf("the rules lack %q:\n%s", want, rules)
		}
	}
	if got := stunPort(60000); got != 53000 {
		t.Fatalf("the probe's port for a high listen port: %d", got)
	}
}

type reflexLink struct {
	*fakeLink
	asked   [][]string
	mapped  []string
	failing error
	gate    chan struct{}
}

func (r *reflexLink) reflexive(_ context.Context, names string, listenPort int, servers []string) ([]string, error) {
	if r.gate != nil {
		<-r.gate
	}
	r.asked = append(r.asked, append([]string{names}, servers...))
	return r.mapped, r.failing
}

func TestANodeSaysItsMappedAddressOnceTheDaemonNamesServers(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	link := &reflexLink{fakeLink: &fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}, mapped: []string{"198.51.100.7:40000"}}
	var said []store.FabricSelf
	view := store.FabricView{Address: "10.200.0.2", Prefix: "10.200.0.0/16"}
	m := &Manager{Interface: "kairo0", ListenPort: 51820, KeyFile: filepath.Join(t.TempDir(), "fabric.key"), Names: "kf", link: link, Now: func() time.Time { return now },
		Sync: func(_ context.Context, self store.FabricSelf) (store.FabricView, error) {
			said = append(said, self)
			return view, nil
		}}
	if err := m.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(link.asked) != 0 || len(said[0].Reflexive) != 0 {
		t.Fatalf("with no servers named: asked %v, said %v", link.asked, said[0].Reflexive)
	}
	view.Stun = []string{"stun.example:3478", "stun2.example:3478"}
	view.Peers = []store.FabricNode{{NodeID: "far", Address: "10.200.0.3", PublicKey: "farkey", Endpoints: []string{"192.168.1.13:51820"}, Reflexive: []string{"203.0.113.9:51820", "192.168.1.13:51820"}, RelayEndpoint: "203.0.113.50:60000"}}
	settled := func() {
		t.Helper()
		for range 400 {
			m.mu.Lock()
			busy := m.mapping
			m.mu.Unlock()
			if !busy {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("the measurement did not end")
	}
	once := func() store.FabricSelf {
		t.Helper()
		if err := m.Once(context.Background()); err != nil {
			t.Fatal(err)
		}
		return said[len(said)-1]
	}
	link.gate = make(chan struct{})
	once()
	if got := once().Reflexive; len(got) != 0 {
		t.Fatalf("the sync waited for STUN: %v", got)
	}
	close(link.gate)
	settled()
	if got := once().Reflexive; len(got) != 1 || got[0] != "198.51.100.7:40000" {
		t.Fatalf("said %v", got)
	}
	if len(link.asked) != 1 || strings.Join(link.asked[0], " ") != "kf stun.example:3478 stun2.example:3478" {
		t.Fatalf("asked %v", link.asked)
	}
	if got := endpointsOf(view.Peers[0]); strings.Join(got, " ") != "192.168.1.13:51820 203.0.113.9:51820 203.0.113.50:60000" {
		t.Fatalf("a peer's endpoints in the order tried: %v", got)
	}
	link.failing = errors.New("no answer")
	link.mapped = nil
	now = now.Add(time.Minute)
	if got := once().Reflexive; len(got) != 1 {
		t.Fatalf("after one failure the last address is still said: %v", got)
	}
	settled()
	now = now.Add(stunKept)
	if got := once().Reflexive; len(got) != 0 {
		t.Fatalf("an address not confirmed for %s is still said: %v", stunKept, got)
	}
	settled()
	link.failing = errMappedPerDestination
	m.mu.Lock()
	m.mapped, m.mappedAt = []string{"198.51.100.7:40000"}, now
	m.mu.Unlock()
	now = now.Add(stunEvery)
	once()
	settled()
	if got := once().Reflexive; len(got) != 0 {
		t.Fatalf("a mapping per destination is said: %v", got)
	}
	view.Stun = nil
	once()
	once()
	if got := once().Reflexive; len(got) != 0 {
		t.Fatalf("an address said once the daemon names no servers: %v", got)
	}
}

func TestTheSTUNRuleRewritesOnlyMarkedPackets(t *testing.T) {
	rules := stunRules("kf", 51820)
	if !strings.Contains(rules, "meta mark 0x4b460057 udp sport 58820 snat to :51820") {
		t.Fatalf("rules:\n%s", rules)
	}
}
