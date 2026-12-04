package fabric

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"sync"

	"kairo/internal/store"
)

func relayKey(r store.FabricRelay) string {
	return fmt.Sprintf("%s|%s|%d|%d", r.A, r.B, r.PortA, r.PortB)
}

type forwarder struct {
	a, b   *net.UDPConn
	hostA  netip.Addr
	hostB  netip.Addr
	mu     sync.Mutex
	peerA  netip.AddrPort
	peerB  netip.AddrPort
	cancel context.CancelFunc
	done   sync.WaitGroup
}

var relayHost net.IP

func listenRelay(port int) (*net.UDPConn, error) {
	return net.ListenUDP("udp", &net.UDPAddr{IP: relayHost, Port: port})
}

func newForwarder(ctx context.Context, r store.FabricRelay) (*forwarder, error) {
	hostA, errA := netip.ParseAddr(r.HostA)
	hostB, errB := netip.ParseAddr(r.HostB)
	if errA != nil || errB != nil {
		return nil, fmt.Errorf("where its sides are is not known yet (a: %q, b: %q)", r.HostA, r.HostB)
	}
	a, err := listenRelay(r.PortA)
	if err != nil {
		return nil, err
	}
	b, err := listenRelay(r.PortB)
	if err != nil {
		a.Close()
		return nil, err
	}
	f := &forwarder{a: a, b: b, hostA: hostA.Unmap(), hostB: hostB.Unmap()}
	ctx, f.cancel = context.WithCancel(ctx)
	f.done.Add(2)
	go f.pump(ctx, a, b, true)
	go f.pump(ctx, b, a, false)
	go func() {
		<-ctx.Done()
		a.Close()
		b.Close()
	}()
	return f, nil
}

func (f *forwarder) pump(ctx context.Context, from, to *net.UDPConn, fromA bool) {
	defer f.done.Done()
	buf := make([]byte, 65535)
	for {
		n, src, err := from.ReadFromUDPAddrPort(buf)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			continue
		}
		f.mu.Lock()
		var dst netip.AddrPort
		if fromA {
			if src.Addr().Unmap() != f.hostA {
				f.mu.Unlock()
				continue
			}
			f.peerA, dst = src, f.peerB
		} else {
			if src.Addr().Unmap() != f.hostB {
				f.mu.Unlock()
				continue
			}
			f.peerB, dst = src, f.peerA
		}
		f.mu.Unlock()
		if dst.IsValid() {
			_, _ = to.WriteToUDPAddrPort(buf[:n], dst)
		}
	}
}

func (f *forwarder) stop() {
	f.cancel()
	f.done.Wait()
}

type relays struct {
	mu  sync.Mutex
	ctx context.Context
	on  map[string]*forwarder
}

func (rs *relays) set(want []store.FabricRelay, logf func(msg string, args ...any)) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.on == nil {
		rs.on = map[string]*forwarder{}
	}
	keyOf := func(r store.FabricRelay) string { return relayKey(r) + "|" + r.HostA + "|" + r.HostB }
	keep := map[string]bool{}
	for _, r := range want {
		keep[keyOf(r)] = true
	}
	for key, f := range rs.on {
		if !keep[key] {
			f.stop()
			delete(rs.on, key)
		}
	}
	for _, r := range want {
		key := keyOf(r)
		if _, ok := rs.on[key]; ok {
			continue
		}
		f, err := newForwarder(rs.ctx, r)
		if err != nil {
			logf("fabric relay not started", "a", r.A, "b", r.B, "error", err)
			continue
		}
		rs.on[key] = f
		logf("fabric relay started", "a", r.A, "b", r.B, "port_a", r.PortA, "port_b", r.PortB)
	}
}
