package fabric

import (
	"context"
	"net"
	"testing"
	"time"

	"kairo/internal/store"
)

func init() { relayHost = net.IPv4(127, 0, 0, 1) }

func freePorts(t *testing.T) (int, int) {
	t.Helper()
	var ports []int
	for range 2 {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		ports = append(ports, c.LocalAddr().(*net.UDPAddr).Port)
	}
	return ports[0], ports[1]
}

func TestARelayPassesDatagramsBothWays(t *testing.T) {
	var pa, pb int
	var rs *relays
	quiet := func(string, ...any) {}
	for try := 1; ; try++ {
		pa, pb = freePorts(t)
		rs = &relays{ctx: context.Background()}
		var notStarted []any
		noted := func(msg string, args ...any) {
			if msg == "fabric relay not started" {
				notStarted = args
			}
		}
		rs.set([]store.FabricRelay{{A: "a", B: "b", PortA: pa, PortB: pb, HostA: "127.0.0.1"}}, quiet)
		if len(rs.on) != 0 {
			t.Fatal("a relay started without where side b is")
		}
		rs.set([]store.FabricRelay{{A: "a", B: "b", PortA: pa, PortB: pb, HostA: "127.0.0.1", HostB: "192.0.2.1"}}, noted)
		rs.set([]store.FabricRelay{{A: "a", B: "b", PortA: pa, PortB: pb, HostA: "127.0.0.1", HostB: "127.0.0.1"}}, noted)
		if len(rs.on) == 1 {
			break
		}
		rs.set(nil, quiet)
		if notStarted == nil || try == 5 {
			t.Fatalf("%d relays after b moved (try %d, not started: %v)", len(rs.on), try, notStarted)
		}
	}
	defer rs.set(nil, quiet)
	listen := func(ip net.IP) *net.UDPConn {
		t.Helper()
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: ip})
		if err != nil {
			t.Skipf("no %s here: %v", ip, err)
		}
		return c
	}
	a, b := listen(net.IPv4(127, 0, 0, 1)), listen(net.IPv4(127, 0, 0, 1))
	defer a.Close()
	defer b.Close()
	relayA := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: pa}
	relayB := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: pb}
	recv := func(c *net.UDPConn, within time.Duration) (string, bool) {
		t.Helper()
		buf := make([]byte, 64)
		c.SetReadDeadline(time.Now().Add(within))
		n, _, err := c.ReadFromUDP(buf)
		if err != nil {
			return "", false
		}
		return string(buf[:n]), true
	}
	a.WriteToUDP([]byte("hello from a"), relayA)
	time.Sleep(50 * time.Millisecond)
	b.WriteToUDP([]byte("hello from b"), relayB)
	if got, _ := recv(a, 2*time.Second); got != "hello from b" {
		t.Fatalf("a got %q", got)
	}
	a.WriteToUDP([]byte("a again"), relayA)
	if got, _ := recv(b, 2*time.Second); got != "a again" {
		t.Fatalf("b got %q", got)
	}
	stranger := listen(net.IPv4(127, 0, 0, 2))
	defer stranger.Close()
	stranger.WriteToUDP([]byte("not a"), relayA)
	if got, ok := recv(b, 300*time.Millisecond); ok {
		t.Fatalf("b got %q from another host", got)
	}
	b.WriteToUDP([]byte("b again"), relayB)
	if got, _ := recv(a, 2*time.Second); got != "b again" {
		t.Fatalf("a got %q after the stranger", got)
	}
	if got, ok := recv(stranger, 300*time.Millisecond); ok {
		t.Fatalf("the stranger got %q", got)
	}
}
