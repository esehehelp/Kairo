//go:build !linux && !windows

package datalink

import (
	"context"
	"errors"
	"net/netip"
)

const Supported = false

func prepareInterface(string) error { return nil }

func takeAddress(context.Context, string, netip.Addr, bool) error {
	return errors.New("links are set up on Linux and Windows nodes only")
}
