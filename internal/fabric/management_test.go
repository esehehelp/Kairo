package fabric

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"kairo/internal/store"
)

func TestTheAgentMovesToManagementOnlyWhileTheDaemonAnswersThere(t *testing.T) {
	lan, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lan.Close()
	go func() {
		for {
			c, err := lan.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	_, port, _ := net.SplitHostPort(lan.Addr().String())
	ml, err := net.Listen("tcp", "127.0.0.2:"+port)
	if err != nil {
		t.Skipf("no second loopback address here: %v", err)
	}
	daemon := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	daemon.Listener.Close()
	daemon.Listener = ml
	daemon.EnableHTTP2 = true
	daemon.StartTLS()
	defer daemon.Close()
	roots := x509.NewCertPool()
	roots.AddCert(daemon.Certificate())
	m := &Manager{view: store.FabricView{Management: "127.0.0.2"}}
	shared := &tls.Config{RootCAs: roots, NextProtos: []string{"h2", "http/1.1"}}
	md := m.PreferManagement("127.0.0.1", port, shared)
	ctx := context.Background()
	to := func() string {
		t.Helper()
		c, err := md.Dial(ctx, "tcp", "127.0.0.1:"+port)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		return c.RemoteAddr().String()
	}
	if got := to(); !strings.HasPrefix(got, "127.0.0.1:") {
		t.Fatalf("management used before it was seen to answer: %s", got)
	}
	if !md.Check(ctx) {
		t.Fatal("no move when the daemon answers over management")
	}
	if got := to(); !strings.HasPrefix(got, "127.0.0.2:") {
		t.Fatalf("not dialled over management once it answers: %s", got)
	}
	if md.Check(ctx) {
		t.Fatal("a second check reported a move")
	}
	m.view.Management = "127.0.0.3"
	if got := to(); !strings.HasPrefix(got, "127.0.0.1:") {
		t.Fatalf("an address never checked was dialled: %s", got)
	}
	m.view.Management = "127.0.0.2"
	if got := to(); !strings.HasPrefix(got, "127.0.0.1:") && !strings.HasPrefix(got, "127.0.0.2:") {
		t.Fatal(got)
	}
	if other, err := md.Dial(ctx, "tcp", "127.0.0.1:1"); err == nil {
		other.Close()
		t.Fatal("a dial to another port was redirected")
	}
	wrong := m.PreferManagement("127.0.0.1", port, &tls.Config{})
	if wrong.Check(ctx) {
		t.Fatal("management trusted without verifying the daemon's identity")
	}
	daemon.Close()
	if !md.Check(ctx) {
		t.Fatal("no move back when the daemon stops answering over management")
	}
	if got := to(); !strings.HasPrefix(got, "127.0.0.1:") {
		t.Fatalf("not back on the configured address: %s", got)
	}
	m.view.Management = "127.0.0.1"
	if md.Check(ctx) || md.current() != "" {
		t.Fatal("management equal to the configured address is a move")
	}
}
