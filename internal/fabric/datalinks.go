package fabric

import (
	"context"
	"strconv"

	"kairo/internal/datalink"
	"kairo/internal/store"
)

func (m *Manager) dataLinkFacts() []store.FabricDataLinkEnd {
	if len(m.DataLinks) == 0 {
		return nil
	}
	read := m.readFacts
	if read == nil {
		read = datalink.ReadFacts
	}
	out := make([]store.FabricDataLinkEnd, 0, len(m.DataLinks))
	for _, l := range m.DataLinks {
		f := read(l.Interface)
		out = append(out, store.FabricDataLinkEnd{Peer: l.Peer, Interface: l.Interface, Kind: store.DataLinkKindNetdev, Present: f.Present, Up: f.Up,
			MTU: f.MTU, MaxMTU: f.MaxMTU, SpeedMbps: f.SpeedMbps, MAC: f.MAC, FixedMTU: f.FixedMTU})
	}
	return out
}

const smallestLinkMTU = 1280

func (m *Manager) alignDataLinks(ctx context.Context, links []store.FabricDataLink) {
	set := m.setMTU
	if set == nil {
		set = datalink.SetMTU
	}
	read := m.readFacts
	if read == nil {
		read = datalink.ReadFacts
	}
	agreed := map[string]int{}
	for _, l := range links {
		agreed[l.Peer] = l.MTU
	}
	want := map[string]int{}
	var order []string
	for _, link := range m.DataLinks {
		mtu := agreed[link.Peer]
		if mtu < smallestLinkMTU {
			continue
		}
		if was, seen := want[link.Interface]; !seen {
			order = append(order, link.Interface)
			want[link.Interface] = mtu
		} else if mtu < was {
			want[link.Interface] = mtu
		}
	}
	for _, iface := range order {
		mtu := want[iface]
		f := read(iface)
		if !f.Present || !f.Up || f.FixedMTU || f.MTU == mtu || f.MaxMTU > 0 && mtu > f.MaxMTU {
			continue
		}
		err := set(ctx, iface, mtu)
		state := "set"
		if err != nil {
			state = err.Error()
		}
		key := iface + " " + strconv.Itoa(f.Index) + " " + strconv.Itoa(mtu)
		m.mu.Lock()
		if m.mtuSaid == nil {
			m.mtuSaid = map[string]string{}
		}
		said := m.mtuSaid[key] == state
		m.mtuSaid[key] = state
		m.mu.Unlock()
		if said {
			continue
		}
		if err != nil {
			m.logger().Warn("data link: MTU not set to the most both ends allow", "interface", iface, "mtu", mtu, "now", f.MTU, "error", err)
			continue
		}
		m.logger().Info("data link: MTU set to the most both ends allow", "interface", iface, "index", f.Index, "mtu", mtu, "was", f.MTU)
	}
}
