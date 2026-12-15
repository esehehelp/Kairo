package fabric

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/windows"
)

type vmStream struct {
	cmd    *exec.Cmd
	in     io.WriteCloser
	out    io.ReadCloser
	errOut *bytes.Buffer
	once   sync.Once
}

func (s *vmStream) stop() {
	s.once.Do(func() {
		s.in.Close()
		s.cmd.Process.Kill()
		go s.cmd.Wait()
	})
}

func (s *vmStream) line(ctx context.Context) (string, error) {
	type got struct {
		line string
		err  error
	}
	ch := make(chan got, 1)
	go func() {
		var b strings.Builder
		one := make([]byte, 1)
		for b.Len() < 256 {
			if _, err := io.ReadFull(s.out, one); err != nil {
				ch <- got{err: err}
				return
			}
			if one[0] == '\n' {
				ch <- got{line: b.String()}
				return
			}
			b.WriteByte(one[0])
		}
		ch <- got{err: errors.New("a line too long")}
	}()
	select {
	case g := <-ch:
		if g.err != nil {
			s.stop()
			if msg := strings.TrimSpace(s.errOut.String()); msg != "" {
				return "", errors.New(msg)
			}
		}
		return g.line, g.err
	case <-ctx.Done():
		s.stop()
		return "", ctx.Err()
	}
}

func (v *vmLink) stream(ctx context.Context, args ...string) (*vmStream, error) {
	s, err := v.streamOnce(ctx, args...)
	if err != nil && (strings.Contains(err.Error(), "Errno = 2") || strings.Contains(err.Error(), "not found")) {
		v.mu.Lock()
		v.installed = false
		v.mu.Unlock()
		s, err = v.streamOnce(ctx, args...)
	}
	return s, err
}

func (v *vmLink) streamOnce(ctx context.Context, args ...string) (*vmStream, error) {
	if err := v.install(ctx); err != nil {
		return nil, err
	}
	cmd := exec.Command(wslcExe(), append([]string{"system", "session", "run", vmBinary, LinkArg}, args...)...)
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NO_WINDOW}
	s := &vmStream{cmd: cmd, errOut: &bytes.Buffer{}}
	cmd.Stderr = s.errOut
	var err error
	if s.in, err = cmd.StdinPipe(); err != nil {
		return nil, err
	}
	if s.out, err = cmd.StdoutPipe(); err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	bindToAgent(cmd)
	ready, err := s.line(ctx)
	if err != nil {
		return nil, fmt.Errorf("fabric-link %s in the wslc VM: %w", strings.Join(args, " "), err)
	}
	if ready+"\n" != streamReady {
		s.stop()
		return nil, fmt.Errorf("fabric-link %s in the wslc VM: said %q", strings.Join(args, " "), ready)
	}
	return s, nil
}

func (v *vmLink) dialFrom(ctx context.Context, addr string) (net.Conn, error) {
	s, err := v.stream(ctx, "dial", addr)
	if err != nil {
		return nil, err
	}
	return newPipeConn(s.out, s.in, s.stop, streamAddr("wslc"), streamAddr(addr)), nil
}

type vmListener struct {
	v     *vmLink
	addr  string
	sock  string
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (v *vmLink) listenAt(ctx context.Context, addr string) (net.Listener, error) {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	l := &vmListener{v: v, addr: addr, sock: vmDir + "/listen-" + port + ".sock", conns: make(chan net.Conn), done: make(chan struct{})}
	serve, err := v.stream(ctx, "serve", addr, l.sock)
	if err != nil {
		return nil, err
	}
	go l.keep(serve)
	for range streamTakers {
		go l.take()
	}
	return l, nil
}

func (l *vmListener) pause(failures int) bool {
	wait := time.Second << min(failures, 5)
	select {
	case <-l.done:
		return false
	case <-time.After(min(wait, 30*time.Second)):
		return true
	}
}

func (l *vmListener) keep(serve *vmStream) {
	for {
		exited := make(chan struct{})
		go func() {
			io.Copy(io.Discard, serve.out)
			close(exited)
		}()
		select {
		case <-l.done:
			serve.stop()
			return
		case <-exited:
			serve.stop()
		}
		for failures := 0; ; failures++ {
			if !l.pause(failures) {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			next, err := l.v.stream(ctx, "serve", l.addr, l.sock)
			cancel()
			if err == nil {
				serve = next
				break
			}
		}
	}
}

func (l *vmListener) take() {
	failures := 0
	for {
		c, err := l.offered()
		if err != nil {
			if !l.pause(failures) {
				return
			}
			failures++
			continue
		}
		failures = 0
		select {
		case l.conns <- c:
		case <-l.done:
			c.Close()
			return
		}
	}
}

func (l *vmListener) offered() (net.Conn, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-l.done:
			cancel()
		case <-ctx.Done():
		}
	}()
	s, err := l.v.stream(ctx, "dial", "unix:"+l.sock)
	if err != nil {
		return nil, err
	}
	c := newPipeConn(s.out, s.in, s.stop, streamAddr(l.addr), nil)
	stop := context.AfterFunc(ctx, func() { c.Close() })
	var remote strings.Builder
	one := make([]byte, 1)
	for {
		if _, err := io.ReadFull(c, one); err != nil {
			c.Close()
			return nil, err
		}
		if one[0] == '\n' {
			break
		}
		if remote.Len() > 64 {
			c.Close()
			return nil, errors.New("the peer's address is too long")
		}
		remote.WriteByte(one[0])
	}
	if _, err := c.Write([]byte("\n")); err != nil || !stop() {
		c.Close()
		return nil, errors.Join(err, ctx.Err())
	}
	c.remote = streamAddr(remote.String())
	return c, nil
}

func (l *vmListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *vmListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

func (l *vmListener) Addr() net.Addr { return streamAddr(l.addr) }
