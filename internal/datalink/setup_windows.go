package datalink

import (
	"context"
	"fmt"
	"net/netip"
)

// Supported says whether this system's agent sets up links.
const Supported = true

const maxInterfaceName = 256

// takeAddress cannot put the address on the interface: a Windows agent does not run as an administrator.
// It says what an administrator does once (the address stays on the adapter).
func takeAddress(_ context.Context, iface string, addr netip.Addr, up bool) error {
	if !up {
		return errDown
	}
	return fmt.Errorf("this node's address is not on the interface, and the agent cannot put it there (it does not run as an administrator); once, as an administrator: netsh interface ipv6 add address %q %s", iface, addr)
}
