package fabric

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func echoServer(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				io.Copy(c, c)
				c.Close()
			}()
		}
	}()
	return ln
}

func dialThrough(t *testing.T, target string) (*pipeConn, chan error) {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := streamDial(context.Background(), target, inR, outW)
		outW.CloseWithError(io.EOF)
		done <- err
	}()
	ready := make([]byte, len(streamReady))
	if _, err := io.ReadFull(outR, ready); err != nil || string(ready) != streamReady {
		t.Fatalf("the stream said %q, %v", ready, err)
	}
	c := newPipeConn(outR, inW, nil, streamAddr("here"), streamAddr(target))
	t.Cleanup(func() { c.Close() })
	return c, done
}

func TestAStreamCarriesBytesBothWaysAndEndsWithItsSender(t *testing.T) {
	ln := echoServer(t)
	c, done := dialThrough(t, ln.Addr().String())
	sent := make([]byte, 3<<20+17)
	rand.Read(sent)
	go func() {
		c.Write(sent)
		c.CloseWrite()
	}()
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, sent) {
		t.Fatalf("%d bytes came back, %d sent, or they differ", len(got), len(sent))
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stream did not end after both sides were done")
	}
}

func TestAStreamThatCannotConnectSaysSoBeforeItIsReady(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	var out bytes.Buffer
	if err := streamDial(context.Background(), addr, strings.NewReader(""), &out); err == nil || out.Len() != 0 {
		t.Fatalf("a dial to a closed port: err %v, said %q", err, out.String())
	}
}

func TestAReadPastItsDeadlineEndsAndALaterReadGoesOn(t *testing.T) {
	ln := echoServer(t)
	c, _ := dialThrough(t, ln.Addr().String())
	c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	buf := make([]byte, 8)
	if _, err := c.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("a read with nothing to read: %v", err)
	}
	var netErr net.Error
	if _, err := c.Read(buf); !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("a read after the deadline is not a timeout: %v", err)
	}
	c.SetReadDeadline(time.Time{})
	if _, err := c.Write([]byte("later")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(c, buf[:5]); err != nil || string(buf[:5]) != "later" {
		t.Fatalf("after the deadline was lifted: %q, %v", buf[:5], err)
	}
	c.Close()
	if _, err := c.Read(buf); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("a read on a closed stream: %v", err)
	}
	if _, err := c.Write(buf); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("a write on a closed stream: %v", err)
	}
}

func TestServedConnectionsReachTakersWithTheirPeersAddress(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	short, err := os.MkdirTemp("", "kfs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(short) })
	sock := filepath.Join(short, "s.sock")
	takers, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	holdR, holdW := io.Pipe()
	var said bytes.Buffer
	served := make(chan error, 1)
	go func() { served <- streamServe(context.Background(), ln, takers, holdR, &said) }()

	take := func() *pipeConn {
		c, _ := dialThrough(t, "unix:"+sock)
		return c
	}
	line := func(c net.Conn) string {
		var b strings.Builder
		one := make([]byte, 1)
		for {
			if _, err := io.ReadFull(c, one); err != nil {
				t.Fatal(err)
			}
			if one[0] == '\n' {
				return b.String()
			}
			b.WriteByte(one[0])
		}
	}
	gone := take()
	gone.Close()
	time.Sleep(50 * time.Millisecond)
	first, second := take(), take()

	clients := map[string]net.Conn{}
	for range 2 {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		clients[c.LocalAddr().String()] = c
	}
	for _, taker := range []*pipeConn{first, second} {
		taker.SetReadDeadline(time.Now().Add(5 * time.Second))
		remote := line(taker)
		if _, err := taker.Write([]byte("\n")); err != nil {
			t.Fatal(err)
		}
		client, ok := clients[remote]
		if !ok {
			t.Fatalf("a taker was told %q, which is neither client (%v)", remote, clients)
		}
		delete(clients, remote)
		if _, err := client.Write([]byte("ping")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 4)
		if _, err := io.ReadFull(taker, buf); err != nil || string(buf) != "ping" {
			t.Fatalf("the taker read %q, %v", buf, err)
		}
		if _, err := taker.Write([]byte("pong")); err != nil {
			t.Fatal(err)
		}
		client.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.ReadFull(client, buf); err != nil || string(buf) != "pong" {
			t.Fatalf("the client read %q, %v", buf, err)
		}
	}
	if said.String() != streamReady {
		t.Fatalf("the server said %q", said.String())
	}
	holdW.Close()
	select {
	case err := <-served:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the server went on after its input ended")
	}
	if c, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second); err == nil {
		c.Close()
		t.Fatal("the port is still open after the server ended")
	}
}

type streamLink struct {
	*fakeLink
	dialed, listened []string
}

func (s *streamLink) dialFrom(_ context.Context, addr string) (net.Conn, error) {
	s.dialed = append(s.dialed, addr)
	a, b := net.Pipe()
	b.Close()
	return a, nil
}

func (s *streamLink) listenAt(_ context.Context, addr string) (net.Listener, error) {
	s.listened = append(s.listened, addr)
	return net.Listen("tcp", "127.0.0.1:0")
}

func TestAHostOffTheFabricReachesFabricAddressesThroughItsLinkAndOthersDirectly(t *testing.T) {
	ln := echoServer(t)
	link := &streamLink{fakeLink: &fakeLink{handshakes: map[string]time.Time{}, endpoints: map[string]string{}}}
	m := &Manager{link: link}
	m.view.Prefix = "10.200.0.0/16"
	dial := m.Dialer()
	if dial == nil {
		t.Fatal("a link that carries streams gives no dialer")
	}
	c, err := dial(context.Background(), "tcp", "10.200.0.7:7475")
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	c, err = dial(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	if len(link.dialed) != 1 || link.dialed[0] != "10.200.0.7:7475" {
		t.Fatalf("through the link: %v", link.dialed)
	}
	on, err := m.Listen(context.Background(), "10.200.0.2:7475")
	if err != nil {
		t.Fatal(err)
	}
	on.Close()
	off, err := m.Listen(context.Background(), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	off.Close()
	if len(link.listened) != 1 || link.listened[0] != "10.200.0.2:7475" {
		t.Fatalf("listening through the link: %v", link.listened)
	}
	if (&Manager{link: &fakeLink{}}).Dialer() != nil {
		t.Fatal("a host on the fabric itself was given a dialer")
	}
}
