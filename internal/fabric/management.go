package fabric

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"net"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"kairo/internal/store"
)

const managementDialTimeout = 3 * time.Second

func (m *Manager) Management() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.view.Management
}

func (m *Manager) PreferManagement(daemonHost string) func(ctx context.Context, network, addr string) (net.Conn, error) {
	var d net.Dialer
	var over atomic.Int32
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		mgmt := m.Management()
		if err != nil || host != daemonHost || mgmt == "" {
			return d.DialContext(ctx, network, addr)
		}
		try, cancel := context.WithTimeout(ctx, managementDialTimeout)
		conn, err := d.DialContext(try, network, net.JoinHostPort(mgmt, port))
		cancel()
		if err == nil {
			if over.Swap(1) != 1 {
				m.logger().Info("fabric: the daemon is reached over the management network", "address", mgmt)
			}
			return conn, nil
		}
		if over.Swap(2) != 2 {
			m.logger().Warn("fabric: the daemon is not reached over the management network; using its configured address", "address", mgmt, "error", err)
		}
		return d.DialContext(ctx, network, addr)
	}
}

func (m *Manager) OwnManagement() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, seg := range m.view.Segments {
		if seg.Purpose == "network" && seg.Name == store.ManagementNetwork && seg.HostAddress != "" {
			host, _, _ := strings.Cut(seg.HostAddress, "/")
			return host
		}
	}
	return ""
}

func CertCovers(certFile, address string) bool {
	body, err := os.ReadFile(certFile)
	if err != nil {
		return false
	}
	ip := net.ParseIP(address)
	for {
		var block *pem.Block
		block, body = pem.Decode(body)
		if block == nil {
			return false
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return false
		}
		if ip != nil {
			return slices.ContainsFunc(cert.IPAddresses, ip.Equal)
		}
		return cert.VerifyHostname(address) == nil
	}
}
