package fabric

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	managementDialTimeout  = 3 * time.Second
	managementCheckTimeout = 5 * time.Second
)

func (m *Manager) Management() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.view.Management
}

type ManagementDialer struct {
	m          *Manager
	daemonHost string
	port       string
	tls        *tls.Config
	d          net.Dialer
	verified   atomic.Value
	moved      atomic.Bool
	mu         sync.Mutex
	onMove     []func()
	notifying  sync.Mutex
}

func (md *ManagementDialer) OnMove(fn func()) {
	md.mu.Lock()
	md.onMove = append(md.onMove, fn)
	md.mu.Unlock()
}

func (m *Manager) PreferManagement(daemonHost, port string, tlsConfig *tls.Config) *ManagementDialer {
	if tlsConfig != nil {
		tlsConfig = tlsConfig.Clone()
	}
	md := &ManagementDialer{m: m, daemonHost: daemonHost, port: port, tls: tlsConfig}
	md.verified.Store("")
	return md
}

func (md *ManagementDialer) target() string {
	mgmt := md.m.Management()
	if mgmt == "" || mgmt == md.daemonHost {
		return ""
	}
	return mgmt
}

func (md *ManagementDialer) current() string {
	v, _ := md.verified.Load().(string)
	return v
}

func (md *ManagementDialer) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	mgmt := md.target()
	if err != nil || host != md.daemonHost || port != md.port {
		return md.d.DialContext(ctx, network, addr)
	}
	if verified := md.current(); verified == "" || verified != mgmt {
		if verified != "" {
			md.moved.Store(true)
		}
		return md.d.DialContext(ctx, network, addr)
	}
	try, cancel := context.WithTimeout(ctx, managementDialTimeout)
	conn, err := md.d.DialContext(try, network, net.JoinHostPort(mgmt, port))
	cancel()
	if err == nil {
		return conn, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if md.verified.CompareAndSwap(mgmt, "") {
		md.m.logger().Warn("fabric: the daemon is not reached over the management network; using its configured address", "address", mgmt, "error", err)
		go md.notify()
	}
	return md.d.DialContext(ctx, network, addr)
}

func (md *ManagementDialer) answers(ctx context.Context, mgmt string) bool {
	cfg := &tls.Config{}
	if md.tls != nil {
		cfg = md.tls.Clone()
	}
	if cfg.ServerName == "" {
		cfg.ServerName = md.daemonHost
	}
	cfg.NextProtos = nil
	transport := &http.Transport{Proxy: nil, TLSClientConfig: cfg, ForceAttemptHTTP2: true, DisableKeepAlives: true, TLSHandshakeTimeout: managementCheckTimeout,
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return md.d.DialContext(ctx, network, net.JoinHostPort(mgmt, md.port))
		}}
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, managementCheckTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+net.JoinHostPort(md.daemonHost, md.port)+"/health", nil)
	if err != nil {
		return false
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (md *ManagementDialer) Check(ctx context.Context) bool {
	mgmt := md.target()
	next := ""
	if mgmt != "" && md.answers(ctx, mgmt) {
		next = mgmt
	}
	was := md.current()
	md.verified.Store(next)
	moved := md.moved.Swap(false)
	switch {
	case next != "" && next != was:
		md.m.logger().Info("fabric: the daemon answers over the management network; connections move there", "address", next)
	case next == "" && was != "":
		md.m.logger().Warn("fabric: the daemon no longer answers over the management network; connections move to its configured address", "address", was)
	}
	if next == was && !moved {
		return false
	}
	md.notify()
	return true
}

func (md *ManagementDialer) notify() {
	md.notifying.Lock()
	defer md.notifying.Unlock()
	md.moved.Store(false)
	md.mu.Lock()
	fns := slices.Clone(md.onMove)
	md.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

func (m *Manager) setAPIReady(address string) {
	m.mu.Lock()
	m.apiReady = address
	m.mu.Unlock()
}

func (m *Manager) APIReady(address string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return address != "" && m.apiReady == address
}
