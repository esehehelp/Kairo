package datalink

import (
	"context"
	"encoding/binary"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

func deviceFacts(i *net.Interface, f *Facts) {
	f.MaxMTU = maxMTU(i.Index)
	if b, err := os.ReadFile("/sys/class/net/" + i.Name + "/speed"); err == nil {
		if n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64); err == nil && n > 0 {
			f.SpeedMbps = n
		}
	}
}

func maxMTU(index int) int {
	tab, err := syscall.NetlinkRIB(syscall.RTM_GETLINK, syscall.AF_UNSPEC)
	if err != nil {
		return 0
	}
	msgs, err := syscall.ParseNetlinkMessage(tab)
	if err != nil {
		return 0
	}
	for i := range msgs {
		m := &msgs[i]
		if m.Header.Type != syscall.RTM_NEWLINK || len(m.Data) < syscall.SizeofIfInfomsg || int(int32(binary.NativeEndian.Uint32(m.Data[4:8]))) != index {
			continue
		}
		attrs, err := syscall.ParseNetlinkRouteAttr(m)
		if err != nil {
			return 0
		}
		for _, a := range attrs {
			if a.Attr.Type == unix.IFLA_MAX_MTU && len(a.Value) >= 4 {
				return int(binary.NativeEndian.Uint32(a.Value))
			}
		}
	}
	return 0
}

func SetMTU(ctx context.Context, iface string, mtu int) error {
	return ip(ctx, "link", "set", "dev", iface, "mtu", strconv.Itoa(mtu))
}
