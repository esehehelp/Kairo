package fabric

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"
)

func TestStreamsThroughTheWslcVM(t *testing.T) {
	host := os.Getenv("KAIRO_TEST_WSLC")
	if host == "" {
		t.Skip("KAIRO_TEST_WSLC is not set: an address of the wslc VM other than loopback, as 172.17.0.1 (the VM sends 127.0.0.1 to Windows); kairo-linux beside the test binary")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	v := &vmLink{}
	addr := net.JoinHostPort(host, "18475")
	ln, err := v.listenAt(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	remotes := make(chan string, 8)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			remotes <- c.RemoteAddr().String()
			go func() {
				io.Copy(c, c)
				c.Close()
			}()
		}
	}()
	for round, size := range []int{5, 64 << 20, 1 << 20, 1 << 20, 1 << 20, 1 << 20} {
		c, err := v.dialFrom(ctx, addr)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		sent := make([]byte, size)
		rand.Read(sent)
		start := time.Now()
		go func() {
			c.Write(sent)
			c.(*pipeConn).CloseWrite()
		}()
		got, err := io.ReadAll(c)
		c.Close()
		if err != nil || !bytes.Equal(got, sent) {
			t.Fatalf("round %d: %d of %d bytes came back, %v", round, len(got), size, err)
		}
		select {
		case remote := <-remotes:
			if _, err := netip.ParseAddrPort(remote); err != nil {
				t.Fatalf("round %d: the accepted stream's peer is %q", round, remote)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d: nothing was accepted", round)
		}
		took := time.Since(start)
		t.Logf("round %d: %d bytes there and back in %s (%.0f MiB/s)", round, size, took.Round(time.Millisecond), float64(size)/(1<<20)/took.Seconds())
	}
	if _, err := v.dialFrom(ctx, net.JoinHostPort(host, "18476")); err == nil {
		t.Fatal("a dial to a port nothing listens on was not refused")
	} else {
		t.Logf("a refused dial says: %v", err)
	}
}
