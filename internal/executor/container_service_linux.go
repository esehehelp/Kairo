//go:build linux

package executor

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"time"

	"golang.org/x/sys/unix"
)

func serviceJoin(s *containerService, logs io.Writer) error {
	want, err := netip.ParsePrefix(s.Address)
	if err != nil || !want.Addr().Is4() {
		return fmt.Errorf("service address %q: %v", s.Address, err)
	}
	deadline := time.Now().Add(serviceAddressWait)
	for {
		if name, ok := interfaceWith(want.Addr()); ok {
			fmt.Fprintf(logs, "kairo container: on the service segment at %s (%s)\n", want.Addr(), name)
			return nil
		}
		if ifi, err := net.InterfaceByName(serviceNIC); err == nil {
			if err := addAddress(ifi.Index, want); err != nil && !errors.Is(err, unix.EEXIST) {
				return fmt.Errorf("give %s the address %s: %w", serviceNIC, want, err)
			}
			if err := setLinkUp(ifi.Index); err != nil {
				return fmt.Errorf("bring %s up: %w", serviceNIC, err)
			}
			continue
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no NIC with %s on the service segment after %s", want, serviceAddressWait)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
