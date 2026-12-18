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

var errDown = errors.New("the interface is down")

type Keeper struct {
	Node   string
	Links  []Link
	Logger *slog.Logger

	prepare func(iface string) error
	take    func(ctx context.Context, iface string, addr netip.Addr, up bool) error
	indexOf func(iface string) int

	said  map[string]string
	index map[string]int
}

func (k *Keeper) interfaceIndex(name string) int {
	if k.indexOf != nil {
		return k.indexOf(name)
	}
	if i, err := net.InterfaceByName(name); err == nil {
		return i.Index
	}
	return 0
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

func (k *Keeper) Once(ctx context.Context) {
	if k.said == nil {
		k.said, k.index = map[string]string{}, map[string]int{}
	}
	addr := Address(k.Node)
	for _, name := range k.interfaces() {
		state := k.keep(ctx, name, addr)
		index := k.interfaceIndex(name)
		if k.said[name] == state && k.index[name] == index {
			continue
		}
		k.said[name], k.index[name] = state, index
		switch state {
		case "ready":
			k.logger().Info("data link: interface ready", "interface", name, "address", addr.String(), "index", index)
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
	all, err := net.Interfaces()
	if err != nil {
		return err.Error()
	}
	at := slices.IndexFunc(all, func(i net.Interface) bool { return i.Name == name })
	if at < 0 {
		return "absent"
	}
	iface := all[at]
	if _, err := zoneOf(all, name); err != nil {
		return err.Error()
	}
	prepare, take := k.prepare, k.take
	if prepare == nil {
		prepare = prepareInterface
	}
	if take == nil {
		take = takeAddress
	}
	if err := prepare(name); err != nil {
		return err.Error()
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
