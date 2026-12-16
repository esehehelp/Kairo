package executor

import (
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"
)

func TestJoiningTheServiceSegmentGivesUpAtItsDeadline(t *testing.T) {
	savedWait, savedWith, savedNIC, savedAdd, savedUp := serviceAddressWait, serviceInterfaceWith, serviceNICByName, serviceAddAddress, serviceSetLinkUp
	t.Cleanup(func() {
		serviceAddressWait, serviceInterfaceWith, serviceNICByName, serviceAddAddress, serviceSetLinkUp = savedWait, savedWith, savedNIC, savedAdd, savedUp
	})
	serviceAddressWait = 500 * time.Millisecond
	serviceInterfaceWith = func(netip.Addr) (string, bool) { return "", false }
	serviceNICByName = func(string) (*net.Interface, error) { return &net.Interface{Index: 7, Name: serviceNIC}, nil }
	var adds atomic.Int64
	serviceAddAddress = func(int, netip.Prefix) error { adds.Add(1); return nil }
	serviceSetLinkUp = func(int) error { return nil }
	joined := make(chan error, 1)
	go func() { joined <- serviceJoin(&containerService{Address: "10.210.0.5/24"}, io.Discard) }()
	select {
	case err := <-joined:
		if err == nil {
			t.Fatal("joined without the address")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("still trying after 5 s, past a wait of %s, having given the address %d times", serviceAddressWait, adds.Load())
	}
	if n := adds.Load(); n > 10 {
		t.Fatalf("the address given %d times in %s: the loop does not wait between tries", n, serviceAddressWait)
	}
}
