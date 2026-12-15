package fabric

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	streamReady       = "ok\n"
	streamDialTimeout = 10 * time.Second
	streamAck         = 5 * time.Second
	streamChunk       = 64 << 10
	streamFrameMax    = 1 << 20
	streamTakers      = 4
)

type streamer interface {
	dialFrom(ctx context.Context, addr string) (net.Conn, error)
	listenAt(ctx context.Context, addr string) (net.Listener, error)
}

func (m *Manager) streams() (streamer, bool) {
	s, ok := m.linkOf().(streamer)
	return s, ok
}

func (m *Manager) Dialer() func(ctx context.Context, network, addr string) (net.Conn, error) {
	if _, ok := m.streams(); !ok {
		return nil
	}
	return m.DialContext
}

func (m *Manager) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if s, ok := m.streams(); ok {
		if host, _, err := net.SplitHostPort(addr); err == nil && m.OnFabric(host) {
			return s.dialFrom(ctx, addr)
		}
	}
	d := net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	return d.DialContext(ctx, network, addr)
}

func (m *Manager) Listen(ctx context.Context, addr string) (net.Listener, error) {
	if s, ok := m.streams(); ok {
		if host, _, err := net.SplitHostPort(addr); err == nil && m.OnFabric(host) {
			return s.listenAt(ctx, addr)
		}
	}
	var lc net.ListenConfig
	return lc.Listen(ctx, "tcp", addr)
}

type streamAddr string

func (streamAddr) Network() string  { return "tcp" }
func (a streamAddr) String() string { return string(a) }

type deadline struct {
	mu     sync.Mutex
	timer  *time.Timer
	cancel chan struct{}
}

func newDeadline() *deadline { return &deadline{cancel: make(chan struct{})} }

func (d *deadline) set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.timer != nil && !d.timer.Stop() {
		<-d.cancel
	}
	d.timer = nil
	closed := false
	select {
	case <-d.cancel:
		closed = true
	default:
	}
	if t.IsZero() {
		if closed {
			d.cancel = make(chan struct{})
		}
		return
	}
	if dur := time.Until(t); dur > 0 {
		if closed {
			d.cancel = make(chan struct{})
		}
		d.timer = time.AfterFunc(dur, func() { close(d.cancel) })
		return
	}
	if !closed {
		close(d.cancel)
	}
}

func (d *deadline) wait() chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cancel
}

type streamRead struct {
	data []byte
	err  error
}

type streamWrite struct {
	data []byte
	done chan error
}

type pipeConn struct {
	r             io.ReadCloser
	w             io.WriteCloser
	stop          func()
	local, remote net.Addr

	rmu    sync.Mutex
	reads  chan streamRead
	rest   []byte
	rerr   error
	wmu    sync.Mutex
	ended  bool
	writes chan streamWrite
	rdl    *deadline
	wdl    *deadline
	done   chan struct{}
	once   sync.Once
}

func newPipeConn(r io.ReadCloser, w io.WriteCloser, stop func(), local, remote net.Addr) *pipeConn {
	c := &pipeConn{
		r: r, w: w, stop: stop, local: local, remote: remote,
		reads: make(chan streamRead), writes: make(chan streamWrite),
		rdl: newDeadline(), wdl: newDeadline(), done: make(chan struct{}),
	}
	go c.pumpIn()
	go c.pumpOut()
	return c
}

func (c *pipeConn) pumpIn() {
	for {
		buf, err := readFrame(c.r)
		if err == nil && len(buf) == 0 {
			err = io.EOF
		}
		select {
		case c.reads <- streamRead{data: buf, err: err}:
		case <-c.done:
			return
		}
		if err != nil {
			return
		}
	}
}

func (c *pipeConn) pumpOut() {
	for {
		select {
		case w := <-c.writes:
			w.done <- writeFrame(c.w, w.data)
		case <-c.done:
			return
		}
	}
}

func readFrame(r io.Reader) ([]byte, error) {
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	n := binary.BigEndian.Uint32(head[:])
	if n > streamFrameMax {
		return nil, fmt.Errorf("a frame of %d bytes", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return buf, nil
}

func writeFrame(w io.Writer, data []byte) error {
	buf := make([]byte, 4+len(data))
	binary.BigEndian.PutUint32(buf, uint32(len(data)))
	copy(buf[4:], data)
	_, err := w.Write(buf)
	return err
}

func (c *pipeConn) Read(p []byte) (int, error) {
	c.rmu.Lock()
	defer c.rmu.Unlock()
	for len(c.rest) == 0 {
		if c.rerr != nil {
			return 0, c.rerr
		}
		select {
		case <-c.done:
			return 0, net.ErrClosed
		case <-c.rdl.wait():
			return 0, os.ErrDeadlineExceeded
		default:
		}
		select {
		case got := <-c.reads:
			c.rest, c.rerr = got.data, got.err
		case <-c.done:
			return 0, net.ErrClosed
		case <-c.rdl.wait():
			return 0, os.ErrDeadlineExceeded
		}
	}
	n := copy(p, c.rest)
	c.rest = c.rest[n:]
	return n, nil
}

func (c *pipeConn) Write(p []byte) (int, error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.ended {
		return 0, io.ErrClosedPipe
	}
	sent := 0
	for len(p) > 0 {
		chunk := p[:min(len(p), streamChunk)]
		if err := c.frame(append([]byte(nil), chunk...)); err != nil {
			return sent, err
		}
		sent += len(chunk)
		p = p[len(chunk):]
	}
	return sent, nil
}

func (c *pipeConn) frame(data []byte) error {
	w := streamWrite{data: data, done: make(chan error, 1)}
	select {
	case <-c.done:
		return net.ErrClosed
	case <-c.wdl.wait():
		return os.ErrDeadlineExceeded
	default:
	}
	select {
	case c.writes <- w:
	case <-c.done:
		return net.ErrClosed
	case <-c.wdl.wait():
		return os.ErrDeadlineExceeded
	}
	select {
	case err := <-w.done:
		return err
	case <-c.done:
		return net.ErrClosed
	case <-c.wdl.wait():
		return os.ErrDeadlineExceeded
	}
}

func (c *pipeConn) Close() error {
	c.once.Do(func() {
		close(c.done)
		c.w.Close()
		c.r.Close()
		if c.stop != nil {
			c.stop()
		}
	})
	return nil
}

func (c *pipeConn) CloseWrite() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.ended {
		return nil
	}
	c.ended = true
	return c.frame(nil)
}

func (c *pipeConn) LocalAddr() net.Addr  { return c.local }
func (c *pipeConn) RemoteAddr() net.Addr { return c.remote }

func (c *pipeConn) SetDeadline(t time.Time) error {
	c.rdl.set(t)
	c.wdl.set(t)
	return nil
}

func (c *pipeConn) SetReadDeadline(t time.Time) error {
	c.rdl.set(t)
	return nil
}

func (c *pipeConn) SetWriteDeadline(t time.Time) error {
	c.wdl.set(t)
	return nil
}

func closeWrite(c io.Closer) {
	if h, ok := c.(interface{ CloseWrite() error }); ok {
		h.CloseWrite()
		return
	}
	c.Close()
}

func streamPipe(c net.Conn, in io.Reader, out io.Writer) error {
	defer c.Close()
	sent := make(chan error, 1)
	go func() {
		for {
			buf, err := readFrame(in)
			if err == nil && len(buf) == 0 {
				closeWrite(c)
				sent <- nil
				return
			}
			if err == nil {
				_, err = c.Write(buf)
			}
			if err != nil {
				c.Close()
				sent <- err
				return
			}
		}
	}()
	buf := make([]byte, streamChunk)
	for {
		n, err := c.Read(buf)
		if n > 0 {
			if werr := writeFrame(out, buf[:n]); werr != nil {
				return werr
			}
		}
		if err == io.EOF {
			if werr := writeFrame(out, nil); werr != nil {
				return werr
			}
			return <-sent
		}
		if err != nil {
			return err
		}
	}
}

func streamDial(ctx context.Context, target string, in io.Reader, out io.Writer) error {
	network, addr := "tcp", target
	if rest, ok := strings.CutPrefix(target, "unix:"); ok {
		network, addr = "unix", rest
	}
	d := net.Dialer{Timeout: streamDialTimeout}
	c, err := d.DialContext(ctx, network, addr)
	if err != nil {
		return err
	}
	if _, err := io.WriteString(out, streamReady); err != nil {
		c.Close()
		return err
	}
	return streamPipe(c, in, out)
}

func streamJoin(a, b net.Conn) {
	done := make(chan struct{})
	go func() {
		io.Copy(a, b)
		closeWrite(a)
		close(done)
	}()
	io.Copy(b, a)
	closeWrite(b)
	<-done
	a.Close()
	b.Close()
}

func streamServe(ctx context.Context, ln, takers net.Listener, in io.Reader, out io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		io.Copy(io.Discard, in)
		cancel()
	}()
	go func() {
		<-ctx.Done()
		ln.Close()
		takers.Close()
	}()
	if _, err := io.WriteString(out, streamReady); err != nil {
		return err
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go func() {
			for {
				t, err := takers.Accept()
				if err != nil {
					c.Close()
					return
				}
				if !streamOffer(t, c.RemoteAddr().String()) {
					t.Close()
					continue
				}
				streamJoin(c, t)
				return
			}
		}()
	}
}

func streamOffer(taker net.Conn, remote string) bool {
	if _, err := io.WriteString(taker, remote+"\n"); err != nil {
		return false
	}
	taker.SetReadDeadline(time.Now().Add(streamAck))
	ack := make([]byte, 1)
	if _, err := io.ReadFull(taker, ack); err != nil || ack[0] != '\n' {
		return false
	}
	return taker.SetReadDeadline(time.Time{}) == nil
}
