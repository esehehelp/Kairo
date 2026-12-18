package datalink

import (
	"context"
	"fmt"
	"net/netip"
)

const Supported = true

func prepareInterface(string) error { return nil }

func takeAddress(_ context.Context, iface string, addr netip.Addr, up bool) error {
	if !up {
		return errDown
	}
	return fmt.Errorf("this node's address is not on the interface, and the agent cannot put it there (it does not run as an administrator); once, as an administrator: netsh interface ipv6 add address %q %s", iface, addr)
}
