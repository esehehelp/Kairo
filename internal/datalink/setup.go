package datalink

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"time"
)

const setupEvery = 30 * time.Second

// errDown is an interface that is there but not up, where the agent cannot bring it up.
var errDown = errors.New("the interface is down")

// Keeper keeps this node's address on the interfaces of its links, bringing an interface up when it appears
// (a USB4 interface exists only while its cable is in).
type Keeper struct {
	Node   string
	Links  []Link
	Logger *slog.Logger

	// take is replaced in tests.
	take func(ctx context.Context, iface string, addr netip.Addr, up bool) error

	said map[string]string
}

func (k *Keeper) logger() *slog.Logger {
	if k.Logger != nil {
		return k.Logger
	}
	return slog.Default()
}

func (k *Keeper) interfaces() []string {
	var out []string
	for _, l := range k.Links {
		if !slices.Contains(out, l.Interface) {
			out = append(out, l.Interface)
		}
	}
	return out
}

// Once makes one pass over the interfaces. What it finds is logged when it changes.
func (k *Keeper) Once(ctx context.Context) {
	if k.said == nil {
		k.said = map[string]string{}
	}
	addr := Address(k.Node)
	for _, name := range k.interfaces() {
		state := k.keep(ctx, name, addr)
		if k.said[name] == state {
			continue
		}
		k.said[name] = state
		switch state {
		case "ready":
			k.logger().Info("data link: interface ready", "interface", name, "address", addr.String())
		case "absent":
			k.logger().Info("data link: no such interface now (its cable is out, or the name is wrong)", "interface", name)
		case "down":
			k.logger().Info("data link: interface down (its cable is out)", "interface", name)
		default:
			k.logger().Warn("data link: interface not set up", "interface", name, "error", state)
		}
	}
}

func (k *Keeper) keep(ctx context.Context, name string, addr netip.Addr) string {
	iface, err := net.InterfaceByName(name)
	if err != nil {
		return "absent"
	}
	up := iface.Flags&net.FlagUp != 0
	has := false
	if addrs, err := iface.Addrs(); err == nil {
		for _, a := range addrs {
			if p, err := netip.ParsePrefix(a.String()); err == nil && p.Addr() == addr {
				has = true
			}
		}
	}
	if up && has {
		return "ready"
	}
	take := k.take
	if take == nil {
		take = takeAddress
	}
	if err := take(ctx, name, addr, up); errors.Is(err, errDown) {
		return "down"
	} else if err != nil {
		return err.Error()
	}
	return "ready"
}

func (k *Keeper) Run(ctx context.Context) {
	ticker := time.NewTicker(setupEvery)
	defer ticker.Stop()
	for {
		k.Once(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
