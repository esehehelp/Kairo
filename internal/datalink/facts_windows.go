package datalink

import (
	"context"
	"fmt"
	"net"
	"unsafe"

	"golang.org/x/sys/windows"
)

func deviceFacts(i *net.Interface, f *Facts) {
	f.MaxMTU, f.FixedMTU = f.MTU, true
	size := uint32(16 << 10)
	for range 3 {
		buf := make([]byte, size)
		first := (*windows.IpAdapterAddresses)(unsafe.Pointer(&buf[0]))
		err := windows.GetAdaptersAddresses(windows.AF_UNSPEC, windows.GAA_FLAG_SKIP_UNICAST|windows.GAA_FLAG_SKIP_ANYCAST|windows.GAA_FLAG_SKIP_MULTICAST|windows.GAA_FLAG_SKIP_DNS_SERVER, 0, first, &size)
		if err == windows.ERROR_BUFFER_OVERFLOW {
			continue
		}
		if err != nil {
			return
		}
		for a := first; a != nil; a = a.Next {
			if int(a.IfIndex) == i.Index || int(a.Ipv6IfIndex) == i.Index {
				if a.TransmitLinkSpeed > 0 && a.TransmitLinkSpeed != ^uint64(0) {
					f.SpeedMbps = int64(a.TransmitLinkSpeed / 1_000_000)
				}
				return
			}
		}
		return
	}
}

func SetMTU(_ context.Context, iface string, mtu int) error {
	return fmt.Errorf("the agent cannot change the MTU of %q (it does not run as an administrator); once, as an administrator: netsh interface ipv6 set subinterface %q mtu=%d store=persistent", iface, iface, mtu)
}
