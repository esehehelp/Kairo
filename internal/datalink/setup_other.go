//go:build !linux && !windows

package datalink

import (
	"context"
	"errors"
	"net/netip"
)

// Supported says whether this system's agent sets up links.
const Supported = false

const maxInterfaceName = 15

func takeAddress(context.Context, string, netip.Addr, bool) error {
	return errors.New("links are set up on Linux and Windows nodes only")
}
