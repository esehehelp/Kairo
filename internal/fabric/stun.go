package fabric

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"time"
)

const (
	stunPortOffset = 7000
	stunTimeout    = 1500 * time.Millisecond
	stunServers    = 4
	stunKept       = 2 * time.Minute
	stunEvery      = 30 * time.Second
	stunMark       = 0x4b460057
)

var errMappedPerDestination = errors.New("this NAT gives every destination its own port, so peers cannot be told where to send")

type reflexer interface {
	reflexive(ctx context.Context, names string, listenPort int, servers []string) ([]string, error)
}

var stunListen = listenStun

type stunDropper interface {
	dropStun(ctx context.Context, names string) error
}

type vmStun struct {
	Addresses      []string `json:"addresses"`
	PerDestination bool     `json:"per_destination,omitempty"`
}

func stunPort(listenPort int) int {
	if p := listenPort + stunPortOffset; p <= 65535 {
		return p
	}
	return listenPort - stunPortOffset
}

func stunRules(names string, listenPort int) string {
	return fmt.Sprintf(`table ip %[1]sstun
delete table ip %[1]sstun
table ip %[1]sstun {
	chain post {
		type nat hook postrouting priority 90; policy accept;
		meta mark %#[4]x udp sport %[2]d snat to :%[3]d
	}
}
`, names, stunPort(listenPort), listenPort, stunMark)
}

func stunAsk(ctx context.Context, c *net.UDPConn, server string) (netip.AddrPort, error) {
	var none netip.AddrPort
	addr, err := net.ResolveUDPAddr("udp4", server)
	if err != nil {
		return none, err
	}
	req := make([]byte, 20)
	binary.BigEndian.PutUint16(req, 0x0001)
	binary.BigEndian.PutUint32(req[4:], 0x2112A442)
	if _, err := rand.Read(req[8:]); err != nil {
		return none, err
	}
	buf := make([]byte, 1500)
	for range 2 {
		if err := ctx.Err(); err != nil {
			return none, err
		}
		if _, err := c.WriteToUDP(req, addr); err != nil {
			return none, err
		}
		c.SetReadDeadline(time.Now().Add(stunTimeout))
		for {
			n, from, err := c.ReadFromUDP(buf)
			if err != nil {
				break
			}
			if !from.IP.Equal(addr.IP) || from.Port != addr.Port || n < 20 || string(buf[4:20]) != string(req[4:20]) {
				continue
			}
			if binary.BigEndian.Uint16(buf) != 0x0101 {
				return none, fmt.Errorf("STUN server %s refused", server)
			}
			return stunMappedAddress(buf[20:n])
		}
	}
	return none, fmt.Errorf("STUN server %s did not answer", server)
}

func stunMappedAddress(attrs []byte) (netip.AddrPort, error) {
	var plain netip.AddrPort
	for len(attrs) >= 4 {
		kind := binary.BigEndian.Uint16(attrs)
		size := int(binary.BigEndian.Uint16(attrs[2:]))
		if size > len(attrs)-4 {
			break
		}
		v := attrs[4 : 4+size]
		if (kind == 0x0020 || kind == 0x0001) && size >= 8 && v[1] == 1 {
			port := binary.BigEndian.Uint16(v[2:])
			ip := [4]byte{v[4], v[5], v[6], v[7]}
			if kind == 0x0020 {
				return netip.AddrPortFrom(netip.AddrFrom4([4]byte{ip[0] ^ 0x21, ip[1] ^ 0x12, ip[2] ^ 0xA4, ip[3] ^ 0x42}), port^0x2112), nil
			}
			plain = netip.AddrPortFrom(netip.AddrFrom4(ip), port)
		}
		attrs = attrs[4+(size+3)&^3:]
	}
	if plain.IsValid() {
		return plain, nil
	}
	return plain, errors.New("a STUN answer without an IPv4 address")
}

func stunMapped(ctx context.Context, port int, servers []string) ([]string, error) {
	c, err := stunListen(ctx, port)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	var seen []netip.AddrPort
	var failed error
	for i, server := range servers {
		if i == stunServers || len(seen) == 2 {
			break
		}
		mapped, err := stunAsk(ctx, c, server)
		if err != nil {
			failed = err
			continue
		}
		seen = append(seen, mapped)
	}
	if len(seen) < 2 {
		return nil, fmt.Errorf("two STUN servers have to answer to tell how this NAT maps: %d did: %w", len(seen), failed)
	}
	if seen[0] != seen[1] {
		return nil, fmt.Errorf("%w (%s and %s)", errMappedPerDestination, seen[0], seen[1])
	}
	return []string{seen[0].String()}, nil
}

func (m *Manager) reflexive(ctx context.Context) []string {
	m.mu.Lock()
	servers := m.view.Stun
	busy, last := m.mapping, m.mapTried
	m.mu.Unlock()
	l := m.linkOf()
	link, ok := l.(reflexer)
	if len(servers) == 0 || !ok {
		m.dropStun(ctx, l)
		return nil
	}
	if !busy && m.now().Sub(last) >= stunEvery {
		m.mu.Lock()
		m.mapping, m.mapTried, m.stunUp = true, m.now(), true
		m.mu.Unlock()
		go m.measure(link, servers)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.now().Sub(m.mappedAt) > stunKept {
		m.mapped = nil
	}
	return m.mapped
}

func (m *Manager) dropStun(ctx context.Context, l link) {
	m.mu.Lock()
	up := m.stunUp || !m.stunChecked
	m.stunUp, m.stunChecked = false, true
	m.mapped = nil
	m.mu.Unlock()
	if d, ok := l.(stunDropper); ok && up {
		if err := d.dropStun(ctx, m.names()); err != nil {
			m.logger().Warn("fabric: the STUN table not removed", "error", err)
		}
	}
}

func (m *Manager) measure(link reflexer, servers []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mapped, err := link.reflexive(ctx, m.names(), m.ListenPort, servers)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mapping = false
	if err == nil {
		m.mapped, m.mappedAt, m.mapError = mapped, m.now(), ""
		return
	}
	if msg := err.Error(); msg != m.mapError {
		m.logger().Warn("fabric: this node's address as others see it not learned", "error", err)
		m.mapError = msg
	}
	if errors.Is(err, errMappedPerDestination) || m.now().Sub(m.mappedAt) > stunKept {
		m.mapped = nil
	}
}
