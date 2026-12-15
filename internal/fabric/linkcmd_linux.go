package fabric

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func LinkCommand(ctx context.Context, args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New("fabric-link: no operation")
	}
	l := nlLink{}
	need := func(n int) error {
		if len(args)-1 < n {
			return fmt.Errorf("fabric-link %s: %d arguments needed", args[0], n)
		}
		return nil
	}
	say := func(v any) error { return json.NewEncoder(stdout).Encode(v) }
	switch args[0] {
	case "ensure":
		if err := need(4); err != nil {
			return err
		}
		bits, err1 := strconv.Atoi(args[3])
		port, err2 := strconv.Atoi(args[4])
		if err := errors.Join(err1, err2); err != nil {
			return err
		}
		return l.ensure(ctx, args[1], args[2], bits, "-", port)
	case "peers":
		if err := need(1); err != nil {
			return err
		}
		peers, err := l.peers(ctx, args[1])
		if err != nil {
			return err
		}
		out := map[string]vmPeer{}
		for k, p := range peers {
			v := vmPeer{Endpoint: p.endpoint}
			if !p.handshake.IsZero() {
				v.HandshakeUnix = p.handshake.Unix()
			}
			out[k] = v
		}
		return say(out)
	case "set-peer":
		if err := need(3); err != nil {
			return err
		}
		endpoint := ""
		if len(args) > 4 {
			endpoint = args[4]
		}
		return l.setPeer(ctx, args[1], args[2], args[3], endpoint)
	case "remove-peer":
		if err := need(2); err != nil {
			return err
		}
		return l.removePeer(ctx, args[1], args[2])
	case "underlay":
		u, err := underlay(ctx)
		if err != nil {
			return err
		}
		return say(u)
	case "set-mtu":
		if err := need(2); err != nil {
			return err
		}
		if _, err := strconv.Atoi(args[2]); err != nil {
			return err
		}
		_, err := run(ctx, "ip", "link", "set", "dev", args[1], "mtu", args[2])
		return err
	case "stun":
		if err := need(3); err != nil {
			return err
		}
		port, err := strconv.Atoi(args[2])
		if err != nil {
			return err
		}
		mapped, err := l.reflexive(ctx, args[1], port, args[3:])
		if errors.Is(err, errMappedPerDestination) {
			return say(vmStun{PerDestination: true})
		}
		if err != nil {
			return err
		}
		return say(vmStun{Addresses: mapped})
	case "dial":
		if err := need(1); err != nil {
			return err
		}
		return streamDial(ctx, args[1], os.Stdin, stdout)
	case "serve":
		if err := need(2); err != nil {
			return err
		}
		ln, takers, err := streamListen(args[1], args[2])
		if err != nil {
			return err
		}
		defer os.Remove(args[2] + ".pid")
		return streamServe(ctx, ln, takers, os.Stdin, stdout)
	case "probe":
		if err := need(1); err != nil {
			return err
		}
		return say(vmProbe{RTTMillis: probe(ctx, args[1])})
	case "sample", "send":
		if err := need(1); err != nil {
			return err
		}
		bytes, took, err := sampleHTTP(ctx, args[1], args[0] == "send")
		if err != nil {
			return err
		}
		return say(vmSample{Bytes: bytes, Seconds: took.Seconds()})
	case "segments":
		if err := need(1); err != nil {
			return err
		}
		vnis, err := linuxSegments(ctx, args[1])
		if err != nil {
			return err
		}
		return say(append([]int{}, vnis...))
	case "segment-ensure":
		if err := need(5); err != nil {
			return err
		}
		vni, err1 := strconv.Atoi(args[2])
		mtu, err2 := strconv.Atoi(args[3])
		port, err3 := strconv.Atoi(args[5])
		if err := errors.Join(err1, err2, err3); err != nil {
			return err
		}
		return linuxEnsureSegment(ctx, args[1], vni, mtu, args[4], port, len(args) < 7 || args[6] != "flood-arp")
	case "segment-remove":
		if err := need(2); err != nil {
			return err
		}
		vni, err := strconv.Atoi(args[2])
		if err != nil {
			return err
		}
		return linuxRemoveSegment(ctx, args[1], vni, false)
	case "router-apply", "router-remove", "router-show":
		if err := need(1); err != nil {
			return err
		}
		r := dockerRouter{name: args[1], dir: vmRouterDir + "/" + args[1]}
		switch args[0] {
		case "router-apply":
			if err := need(2); err != nil {
				return err
			}
			r.hostname = args[2]
			var files map[string]string
			if err := json.NewDecoder(os.Stdin).Decode(&files); err != nil {
				return fmt.Errorf("router-apply: FRR's files on stdin: %w", err)
			}
			return r.apply(ctx, files)
		case "router-remove":
			return r.remove(ctx)
		default:
			if err := need(2); err != nil {
				return err
			}
			out, err := r.show(ctx, args[2])
			if err != nil {
				return err
			}
			_, err = stdout.Write(out)
			return err
		}
	}
	return fmt.Errorf("fabric-link: unknown operation %q", args[0])
}

func underlay(ctx context.Context) (vmUnderlay, error) {
	out, err := run(ctx, "ip", "-4", "-o", "route", "show", "default")
	if err != nil {
		return vmUnderlay{}, err
	}
	f := strings.Fields(string(out))
	dev := ""
	for i := 0; i+1 < len(f); i++ {
		if f[i] == "dev" {
			dev = f[i+1]
			break
		}
	}
	if dev == "" {
		return vmUnderlay{}, errors.New("no default route")
	}
	iface, err := net.InterfaceByName(dev)
	if err != nil {
		return vmUnderlay{}, err
	}
	u := vmUnderlay{Interface: dev, MTU: iface.MTU}
	addrs, _ := iface.Addrs()
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil {
			u.Address = n.IP.String()
			break
		}
	}
	return u, nil
}

func streamListen(addr, sock string) (net.Listener, net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if errors.Is(err, syscall.EADDRINUSE) && stopStaleServe(sock) {
		for range 20 {
			time.Sleep(100 * time.Millisecond)
			if ln, err = net.Listen("tcp", addr); err == nil {
				break
			}
		}
	}
	if err != nil {
		return nil, nil, err
	}
	if err := os.MkdirAll(filepath.Dir(sock), 0o700); err != nil {
		ln.Close()
		return nil, nil, err
	}
	os.Remove(sock)
	takers, err := net.Listen("unix", sock)
	if err != nil {
		ln.Close()
		return nil, nil, err
	}
	if err := errors.Join(os.Chmod(sock, 0o600), os.WriteFile(sock+".pid", []byte(strconv.Itoa(os.Getpid())), 0o600)); err != nil {
		ln.Close()
		takers.Close()
		return nil, nil, err
	}
	return ln, takers, nil
}

func stopStaleServe(sock string) bool {
	b, err := os.ReadFile(sock + ".pid")
	if err != nil {
		return false
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 1 || pid == os.Getpid() {
		return false
	}
	cmdline, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cmdline")
	if err != nil || !strings.Contains(string(cmdline), LinkArg+"\x00serve\x00") {
		return false
	}
	return syscall.Kill(pid, syscall.SIGTERM) == nil
}
