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

func (m *Manager) alignDataLinks(ctx context.Context, links []store.FabricDataLink) {
	set := m.setMTU
	if set == nil {
		set = datalink.SetMTU
	}
	for _, l := range links {
		if l.MTU <= 0 || !l.Local.Present || !l.Local.Up || l.Local.FixedMTU || l.Local.MTU == l.MTU {
			continue
		}
		err := set(ctx, l.Local.Interface, l.MTU)
		state := "set"
		if err != nil {
			state = err.Error()
		}
		key := l.Local.Interface + " " + strconv.Itoa(l.MTU)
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
			m.logger().Warn("data link: MTU not set to the most both ends allow", "interface", l.Local.Interface, "peer", l.Peer, "mtu", l.MTU, "now", l.Local.MTU, "error", err)
			continue
		}
		m.logger().Info("data link: MTU set to the most both ends allow", "interface", l.Local.Interface, "peer", l.Peer, "mtu", l.MTU, "was", l.Local.MTU)
	}
}
