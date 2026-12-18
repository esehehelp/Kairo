package datalink

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"kairo/internal/tlsutil"
)

func TestALinkOverAVethPairCarriesTheTransfer(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("not root: no veth pair can be made (without root: go test -c, then unshare -Urn ./datalink.test -test.run VethPair)")
	}
	ctx := context.Background()
	if err := ip(ctx, "link", "add", "kdl-a", "type", "veth", "peer", "name", "kdl-b"); err != nil {
		t.Skipf("no veth pair here: %v", err)
	}
	t.Cleanup(func() { _ = ip(ctx, "link", "del", "kdl-a") })
	_ = ip(ctx, "link", "set", "dev", "lo", "up")
	quiet := slog.New(slog.DiscardHandler)
	for node, iface := range map[string]string{"a": "kdl-a", "b": "kdl-b"} {
		k := &Keeper{Node: node, Links: []Link{{Peer: "other", Interface: iface}}, Logger: quiet}
		if state := k.keep(ctx, iface, Address(node)); state != "ready" {
			t.Fatalf("%s: %s", iface, state)
		}
		if state := k.keep(ctx, iface, Address(node)); state != "ready" {
			t.Fatalf("%s, a second pass: %s", iface, state)
		}
		for _, name := range []string{"accept_ra", "autoconf"} {
			if b, err := os.ReadFile("/proc/sys/net/ipv6/conf/" + iface + "/" + name); err != nil || strings.TrimSpace(string(b)) != "0" {
				t.Fatalf("%s: %s is %q (%v), want 0: a router's advertisement over the cable would be taken", iface, name, b, err)
			}
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for !Ready("kdl-a") || !Ready("kdl-b") {
		if time.Now().After(deadline) {
			t.Fatal("the veth pair has no carrier")
		}
		time.Sleep(10 * time.Millisecond)
	}

	dir := t.TempDir()
	if err := tlsutil.InitCA(dir); err != nil {
		t.Fatal(err)
	}
	if err := tlsutil.IssueServer(dir, []string{"10.200.0.9"}); err != nil {
		t.Fatal(err)
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server-key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", ":0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	from := make(chan string, 4)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				if conn.(*tls.Conn).Handshake() == nil {
					from <- conn.RemoteAddr().String()
				}
				_, _ = conn.Read(make([]byte, 1))
			}()
		}
	}()
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	client, err := tlsutil.ClientConfig(ca)
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	d := &Dialer{Links: []Link{{Peer: "b", Interface: "kdl-a"}}, TLS: client,
		Logger: slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Next: func(context.Context, string, string) (net.Conn, error) {
			t.Error("the transfer went the usual way")
			return nil, os.ErrNotExist
		}}
	conn, err := d.Dial(ctx, "tcp", net.JoinHostPort("10.200.0.9", port))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if got, err := netip.ParseAddrPort(conn.RemoteAddr().String()); err != nil || got.Addr().WithZone("") != Address("b") || strconv.Itoa(int(got.Port())) != port {
		t.Fatalf("dialed %s, want node b's address %s on the pair at port %s", conn.RemoteAddr(), Address("b"), port)
	}
	select {
	case got := <-from:
		if host, _, _ := net.SplitHostPort(got); !strings.HasSuffix(host, "%kdl-b") {
			t.Fatalf("the server saw %s, want a connection that came in at its end of the pair", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server saw no handshake over the pair")
	}
}

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}
