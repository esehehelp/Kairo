package datalink

import (
	"bytes"
	"context"
	"fmt"
	"net/netip"
	"os/exec"
	"strings"
)

// Supported says whether this system's agent sets up links.
const Supported = true

const maxInterfaceName = 15

func ip(ctx context.Context, args ...string) error {
	var errOut bytes.Buffer
	cmd := exec.CommandContext(ctx, "ip", args...)
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("ip %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(errOut.String()))
	}
	return nil
}

// takeAddress brings the interface up and puts the address on it. The address skips duplicate detection: it is this node's alone
// by construction, and a tentative address would refuse connections for its first second.
func takeAddress(ctx context.Context, iface string, addr netip.Addr, up bool) error {
	if !up {
		if err := ip(ctx, "link", "set", "dev", iface, "up"); err != nil {
			return err
		}
	}
	return ip(ctx, "-6", "addr", "replace", addr.String()+"/64", "dev", iface, "nodad")
}
