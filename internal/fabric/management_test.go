package fabric

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

func TestTheDaemonIsDialledOverManagementFirst(t *testing.T) {
	lan, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lan.Close()
	_, port, _ := net.SplitHostPort(lan.Addr().String())
	mgmt, err := net.Listen("tcp", "127.0.0.2:"+port)
	if err != nil {
		t.Skipf("no second loopback address here: %v", err)
	}
	accepted := make(chan string, 4)
	for _, l := range []net.Listener{lan, mgmt} {
		go func(l net.Listener) {
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				accepted <- c.LocalAddr().String()
				c.Close()
			}
		}(l)
	}
	m := &Manager{view: store.FabricView{Management: "127.0.0.2"}}
	dial := m.PreferManagement("127.0.0.1")
	via := func(addr string) string {
		t.Helper()
		c, err := dial(context.Background(), "tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		c.Close()
		return <-accepted
	}
	if got := via("127.0.0.1:" + port); !strings.HasPrefix(got, "127.0.0.2:") {
		t.Fatalf("the daemon was dialled at %s, not over management", got)
	}
	mgmt.Close()
	if got := via("127.0.0.1:" + port); !strings.HasPrefix(got, "127.0.0.1:") {
		t.Fatalf("no fallback to the configured address: %s", got)
	}
	m.view.Management = ""
	if got := via("127.0.0.1:" + port); !strings.HasPrefix(got, "127.0.0.1:") {
		t.Fatalf("without a management address: %s", got)
	}
}

func TestACertificateCoversAnAddressOnlyIfItNamesIt(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.ParseIP("10.200.0.2"), net.ParseIP("10.201.1.2")}, DNSNames: []string{"pve0"}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "pack.pem")
	if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if !CertCovers(p, "10.201.1.2") || !CertCovers(p, "pve0") {
		t.Fatal("a named address is not covered")
	}
	if CertCovers(p, "10.201.1.3") || CertCovers(p, "pve1") || CertCovers(filepath.Join(t.TempDir(), "none.pem"), "10.201.1.2") {
		t.Fatal("an address not named is covered")
	}
	m := &Manager{view: store.FabricView{Segments: []store.FabricSegment{{Purpose: "service", HostAddress: "10.201.0.2/24"}, {Purpose: "network", Name: store.ManagementNetwork, HostAddress: "10.201.1.2/24"}}}}
	if got := m.OwnManagement(); got != "10.201.1.2" {
		t.Fatalf("own management address %q", got)
	}
}
