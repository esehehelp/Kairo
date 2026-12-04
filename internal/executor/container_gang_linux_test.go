package executor

import (
	"bytes"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"net/netip"
)

func gangMembers(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "127.0.0." + strconv.Itoa(11+i) + "/8"
	}
	return out
}

func TestGangBarrierPassesOnceEveryMemberReachedEveryOther(t *testing.T) {
	members := gangMembers(3)
	errs := make([]error, len(members))
	var wg sync.WaitGroup
	for r := range members {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r == len(members)-1 {
				time.Sleep(time.Second)
			}
			g := &containerGang{Members: members, Rank: r, Placement: "gpl_1", Address: members[r]}
			errs[r] = gangBarrier(g, netip.MustParsePrefix(members[r]).Addr(), io.Discard, nil, 20*time.Second)
		}()
	}
	wg.Wait()
	for r, err := range errs {
		if err != nil {
			t.Fatalf("member %d: %v", r, err)
		}
	}
}

func TestGangBarrierGivesUpOnAMissingMember(t *testing.T) {
	members := gangMembers(2)
	stranger, err := net.Listen("tcp", net.JoinHostPort("127.0.0.12", strconv.Itoa(gangBarrierPort)))
	if err != nil {
		t.Fatal(err)
	}
	defer stranger.Close()
	go func() {
		for {
			c, err := stranger.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(100 * time.Millisecond):
			}
			c, err := net.Dial("tcp", net.JoinHostPort("127.0.0.11", strconv.Itoa(gangBarrierPort)))
			if err != nil {
				continue
			}
			_, _ = io.WriteString(c, gangHello("gpl_other", 1))
			c.Close()
		}
	}()
	var logs bytes.Buffer
	g := &containerGang{Members: members, Rank: 0, Placement: "gpl_1", Address: members[0]}
	err = gangBarrier(g, netip.MustParsePrefix(members[0]).Addr(), &logs, nil, 2*time.Second)
	if err == nil || !strings.Contains(err.Error(), "members 1 not reached, members 1 not heard from") {
		t.Fatalf("barrier with a stranger: %v", err)
	}
}

func TestGangBarrierEndsOnAStop(t *testing.T) {
	members := gangMembers(2)
	stop := make(chan os.Signal, 1)
	stop <- os.Interrupt
	g := &containerGang{Members: members, Rank: 0, Placement: "gpl_1", Address: members[0]}
	if err := gangBarrier(g, netip.MustParsePrefix(members[0]).Addr(), io.Discard, stop, time.Minute); err != errStoppedAtBarrier {
		t.Fatalf("stopped barrier: %v", err)
	}
}

func TestAnInterfaceIsGivenItsAddressOverNetlink(t *testing.T) {
	lo, err := net.InterfaceByName("lo")
	if err != nil {
		t.Skip("no loopback interface:", err)
	}
	want := netip.MustParsePrefix("127.0.0.99/8")
	if err := addAddress(lo.Index, want); err != nil {
		if os.Geteuid() != 0 || strings.Contains(err.Error(), "not permitted") {
			t.Skip("cannot change interfaces here:", err)
		}
		t.Fatal(err)
	}
	if name, ok := interfaceWith(want.Addr()); !ok || name != "lo" {
		t.Fatalf("address on %q (%v)", name, ok)
	}
	if err := addAddress(lo.Index, want); err == nil {
		t.Fatal("the same address given twice")
	}
	if err := setLinkUp(lo.Index); err != nil {
		t.Fatal(err)
	}
}

func TestGangBarrierTakesAHelloOnlyFromItsMember(t *testing.T) {
	members := gangMembers(2)
	self := netip.MustParsePrefix(members[0]).Addr()
	done := make(chan error, 1)
	go func() {
		g := &containerGang{Members: members, Rank: 0, Placement: "gpl_1", Address: members[0]}
		done <- gangBarrier(g, self, io.Discard, nil, 3*time.Second)
	}()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		dialer := net.Dialer{Timeout: time.Second, LocalAddr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 77)}}
		conn, err := dialer.Dial("tcp", net.JoinHostPort(self.String(), strconv.Itoa(gangBarrierPort)))
		if err != nil {
			continue
		}
		io.WriteString(conn, gangHello("gpl_1", 1))
		conn.Close()
	}
	if err := <-done; err == nil || !strings.Contains(err.Error(), "members 1 not heard from") {
		t.Fatalf("a hello from another address: %v", err)
	}
}
