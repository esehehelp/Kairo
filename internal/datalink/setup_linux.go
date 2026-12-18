package datalink

import (
	"bytes"
	"context"
	"fmt"
	"net/netip"
	"os"
	"os/exec"
	"strings"
)

const Supported = true

func ip(ctx context.Context, args ...string) error {
	var errOut bytes.Buffer
	cmd := exec.CommandContext(ctx, "ip", args...)
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("ip %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(errOut.String()))
	}
	return nil
}

func prepareInterface(iface string) error {
	for _, name := range []string{"accept_ra", "autoconf"} {
		path := "/proc/sys/net/ipv6/conf/" + iface + "/" + name
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.TrimSpace(string(b)) == "0" {
			continue
		}
		if err := os.WriteFile(path, []byte("0\n"), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func takeAddress(ctx context.Context, iface string, addr netip.Addr, up bool) error {
	if !up {
		if err := ip(ctx, "link", "set", "dev", iface, "up"); err != nil {
			return err
		}
	}
	return ip(ctx, "-6", "addr", "replace", addr.String()+"/64", "dev", iface, "nodad")
}
