package executor

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"kairo/internal/store"
)

const resolvConfPath = "/etc/resolv.conf"

func nameserverFirst(path, staged, nameserver string) error {
	old, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	body := resolvWithNameserver(old, nameserver)
	if os.WriteFile(path, body, 0o644) == nil {
		return nil
	}
	if err := os.WriteFile(staged, body, 0o644); err != nil {
		return err
	}
	if err := unix.Mount(staged, path, "", unix.MS_BIND, ""); err != nil {
		return fmt.Errorf("bind %s over %s: %w", staged, path, err)
	}
	return nil
}

var errOffLANUnmet = errors.New("off the LAN without a way out")

func routeMessage(index int, gateway netip.Addr) []byte {
	msg := make([]byte, unix.SizeofRtMsg)
	msg[0] = unix.AF_INET
	msg[4] = unix.RT_TABLE_MAIN
	msg[5] = unix.RTPROT_BOOT
	msg[6] = unix.RT_SCOPE_UNIVERSE
	msg[7] = unix.RTN_UNICAST
	a := gateway.As4()
	msg = append(msg, rtattr(unix.RTA_GATEWAY, a[:])...)
	oif := make([]byte, 4)
	binary.NativeEndian.PutUint32(oif, uint32(index))
	return append(msg, rtattr(unix.RTA_OIF, oif)...)
}

func defaultRouteVia(gateway, iface string) error {
	gw, err := netip.ParseAddr(gateway)
	if err != nil || !gw.Is4() {
		return fmt.Errorf("gateway %q is no IPv4 address", gateway)
	}
	ifi, err := net.InterfaceByName(iface)
	if err != nil {
		return err
	}
	return netlinkRequest(unix.RTM_NEWROUTE, unix.NLM_F_CREATE|unix.NLM_F_REPLACE, routeMessage(ifi.Index, gw))
}

var (
	serviceInterfaceWith = interfaceWith
	serviceNICByName     = net.InterfaceByName
	serviceAddAddress    = addAddress
	serviceSetLinkUp     = setLinkUp
)

func serviceJoin(s *containerService, logs io.Writer) error {
	want, err := netip.ParsePrefix(s.Address)
	if err != nil || !want.Addr().Is4() {
		return fmt.Errorf("service address %q: %v", s.Address, err)
	}
	deadline := time.Now().Add(serviceAddressWait)
	for {
		if name, ok := serviceInterfaceWith(want.Addr()); ok {
			fmt.Fprintf(logs, "kairo container: on the service segment at %s (%s)\n", want.Addr(), name)
			if s.Gateway != "" {
				var err error
				for routeBy := time.Now().Add(offLANRouteWait); ; time.Sleep(500 * time.Millisecond) {
					if err = defaultRouteVia(s.Gateway, name); err == nil || time.Now().After(routeBy) {
						break
					}
				}
				if err != nil {
					return fmt.Errorf("%w: no default route via the node's egress %s: %v", errOffLANUnmet, s.Gateway, err)
				}
				fmt.Fprintf(logs, "kairo container: off the LAN, the default route via the node's egress %s\n", s.Gateway)
			}
			if s.Nameserver != "" {
				if err := nameserverFirst(resolvConfPath, filepath.Join(containerRunDir, "resolv.conf"), s.Nameserver); err != nil {
					fmt.Fprintf(logs, "kairo container: names under %s not resolved here: %v\n", store.ServiceDomain, err)
				}
			}
			return nil
		}
		if ifi, err := serviceNICByName(serviceNIC); err == nil {
			if err := os.WriteFile("/proc/sys/net/ipv6/conf/"+serviceNIC+"/disable_ipv6", []byte("1\n"), 0o644); err != nil {
				fmt.Fprintf(logs, "kairo container: IPv6 left on %s: %v\n", serviceNIC, err)
			}
			if err := serviceAddAddress(ifi.Index, want); err != nil && !errors.Is(err, unix.EEXIST) {
				return fmt.Errorf("give %s the address %s: %w", serviceNIC, want, err)
			}
			if err := serviceSetLinkUp(ifi.Index); err != nil {
				return fmt.Errorf("bring %s up: %w", serviceNIC, err)
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no NIC with %s on the service segment after %s", want, serviceAddressWait)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
