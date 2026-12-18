//go:build !linux && !windows

package datalink

import (
	"context"
	"errors"
	"net"
)

func deviceFacts(*net.Interface, *Facts) {}

func SetMTU(context.Context, string, int) error {
	return errors.New("links are set up on Linux and Windows nodes only")
}
