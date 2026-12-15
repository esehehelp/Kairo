//go:build !linux && !windows

package fabric

import (
	"context"
	"errors"
	"io"

	"kairo/internal/store"
)

var errUnsupported = errors.New("the fabric is not yet made on this system (Linux, and Windows in its wslc VM)")

const (
	hostOnFabric = false
	hostReached  = false
)

type noLink struct{}

func newLink() link { return noLink{} }

func (noLink) ensure(context.Context, string, string, int, string, int) error { return errUnsupported }
func (noLink) peers(context.Context, string) (map[string]peerSeen, error) {
	return nil, errUnsupported
}
func (noLink) setPeer(context.Context, string, string, string, string) error { return errUnsupported }
func (noLink) removePeer(context.Context, string, string) error              { return errUnsupported }

func LinkCommand(context.Context, []string, io.Writer) error { return errUnsupported }

func (noLink) segments(context.Context, string) ([]int, error) { return nil, errUnsupported }
func (noLink) ensureSegment(context.Context, string, store.FabricSegment, string, int) error {
	return errUnsupported
}
func (noLink) removeSegment(context.Context, string, int) error { return errUnsupported }
func (noLink) router(string, string, string) router             { return nil }

func segmentDevice(names string, vni int) string {
	bridge, _ := segmentDevices(names, vni)
	return bridge
}
