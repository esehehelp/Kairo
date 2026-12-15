package fabric

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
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
	healthy    atomic.Bool
	at         atomic.Value
}

func (m *Manager) PreferManagement(daemonHost, port string, tlsConfig *tls.Config) *ManagementDialer {
	return &ManagementDialer{m: m, daemonHost: daemonHost, port: port, tls: tlsConfig}
}

func (md *ManagementDialer) target() string {
	mgmt := md.m.Management()
	if mgmt == "" || mgmt == md.daemonHost {
		return ""
	}
	return mgmt
}

func (md *ManagementDialer) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	mgmt := md.target()
	if err != nil || host != md.daemonHost || port != md.port || mgmt == "" || !md.healthy.Load() {
		return md.d.DialContext(ctx, network, addr)
	}
	md.at.Store(mgmt)
	try, cancel := context.WithTimeout(ctx, managementDialTimeout)
	conn, err := md.d.DialContext(try, network, net.JoinHostPort(mgmt, port))
	cancel()
	if err == nil {
		return conn, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if md.healthy.Swap(false) {
		md.m.logger().Warn("fabric: the daemon is not reached over the management network; using its configured address", "address", mgmt, "error", err)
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
	transport := &http.Transport{Proxy: nil, TLSClientConfig: cfg, DisableKeepAlives: true,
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
	return resp.StatusCode < 500
}

func (md *ManagementDialer) Check(ctx context.Context) bool {
	mgmt := md.target()
	healthy := mgmt != "" && md.answers(ctx, mgmt)
	if healthy {
		md.at.Store(mgmt)
	}
	was := md.healthy.Swap(healthy)
	switch {
	case healthy && !was:
		md.m.logger().Info("fabric: the daemon answers over the management network; connections move there", "address", mgmt)
	case !healthy && was:
		md.m.logger().Warn("fabric: the daemon no longer answers over the management network; connections move to its configured address", "address", md.at.Load())
	}
	return healthy != was
}
