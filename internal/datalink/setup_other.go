//go:build !linux

package datalink

import (
	"context"
	"errors"
	"net/netip"
)

// Supported says whether this system's agent sets up links.
const Supported = false

func takeAddress(context.Context, string, netip.Addr, bool) error {
	return errors.New("links are set up on Linux nodes only")
}
