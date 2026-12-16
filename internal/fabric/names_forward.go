package fabric

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/dns/dnsmessage"
)

const (
	forwardUDPMax  = 1232
	forwardTimeout = 2 * time.Second
	forwardSlots   = 64
	resolversFresh = 30 * time.Second
)

var resolvConfPath = "/etc/resolv.conf"

var privateZones = func() []string {
	zones := []string{"10.in-addr.arpa", "168.192.in-addr.arpa", "127.in-addr.arpa", "254.169.in-addr.arpa", "0.in-addr.arpa",
		"ip6.arpa", "local", "lan", "home.arpa", "localhost", "localdomain", "internal"}
	for i := 16; i <= 31; i++ {
		zones = append(zones, strconv.Itoa(i)+".172.in-addr.arpa")
	}
	for i := 64; i <= 127; i++ {
		zones = append(zones, strconv.Itoa(i)+".100.in-addr.arpa")
	}
	return zones
}()

func privateName(name string) bool {
	for _, z := range privateZones {
		if name == z || strings.HasSuffix(name, "."+z) {
			return true
		}
	}
	return false
}

func forwardable(req []byte) (dnsmessage.Header, []dnsmessage.Question, int, bool) {
	var p dnsmessage.Parser
	h, err := p.Start(req)
	if err != nil || h.Response || h.OpCode != 0 {
		return h, nil, 0, false
	}
	questions, err := p.AllQuestions()
	if err != nil || len(questions) != 1 {
		return h, questions, 0, false
	}
	name := questionName(questions[0])
	if inServiceDomain(name) || privateName(name) {
		return h, questions, 0, false
	}
	return h, questions, min(udpSizeOf(&p), forwardUDPMax), true
}

func (s *nameServer) forward(req []byte, h dnsmessage.Header, questions []dnsmessage.Question, limit int) []byte {
	self := netip.AddrPortFrom(s.addr, uint16(s.port()))
	for _, up := range s.upstreams() {
		if up == self {
			continue
		}
		resp, err := exchangeDNS(s.ctx, up, req, limit > 0, time.Now().Add(forwardTimeout))
		if err != nil {
			continue
		}
		if limit > 0 && len(resp) > limit {
			return truncatedReply(resp, h, questions)
		}
		return resp
	}
	return reply(h, questions, dnsmessage.RCodeServerFailure, false, nil, limit)
}

func truncatedReply(resp []byte, h dnsmessage.Header, questions []dnsmessage.Question) []byte {
	var p dnsmessage.Parser
	got, err := p.Start(resp)
	if err != nil {
		return reply(h, questions, dnsmessage.RCodeServerFailure, false, nil, plainUDPSize)
	}
	got.Truncated = true
	out, err := (&dnsmessage.Message{Header: got, Questions: questions}).Pack()
	if err != nil {
		return reply(h, questions, dnsmessage.RCodeServerFailure, false, nil, plainUDPSize)
	}
	return out
}

func answersQuery(req, resp []byte) bool {
	if len(resp) < 12 || !bytes.Equal(resp[:2], req[:2]) || resp[2]&0x80 == 0 {
		return false
	}
	var asked, answered dnsmessage.Parser
	qh, err1 := asked.Start(req)
	rh, err2 := answered.Start(resp)
	if err1 != nil || err2 != nil || qh.OpCode != rh.OpCode {
		return false
	}
	q, err1 := asked.AllQuestions()
	r, err2 := answered.AllQuestions()
	if err1 != nil || err2 != nil || len(q) != len(r) {
		return false
	}
	for i := range q {
		if !strings.EqualFold(q[i].Name.String(), r[i].Name.String()) || q[i].Type != r[i].Type || q[i].Class != r[i].Class {
			return false
		}
	}
	return true
}

func exchangeDNS(ctx context.Context, up netip.AddrPort, req []byte, udpFirst bool, deadline time.Time) ([]byte, error) {
	if udpFirst {
		resp, err := exchangeUDP(ctx, up, req, deadline)
		if err != nil {
			return nil, err
		}
		if resp[2]&0x02 == 0 {
			return resp, nil
		}
	}
	return exchangeTCP(ctx, up, req, deadline)
}

func exchangeUDP(ctx context.Context, up netip.AddrPort, req []byte, deadline time.Time) ([]byte, error) {
	d := net.Dialer{Deadline: deadline}
	conn, err := d.DialContext(ctx, "udp4", up.String())
	if err != nil {
		return nil, err
	}
	c := conn.(*net.UDPConn)
	defer c.Close()
	_ = c.SetDeadline(deadline)
	if _, err := c.Write(req); err != nil {
		return nil, err
	}
	buf := make([]byte, 65535)
	for {
		n, err := c.Read(buf)
		if err != nil {
			return nil, err
		}
		if answersQuery(req, buf[:n]) {
			return buf[:n], nil
		}
	}
}

func exchangeTCP(ctx context.Context, up netip.AddrPort, req []byte, deadline time.Time) ([]byte, error) {
	d := net.Dialer{Deadline: deadline}
	c, err := d.DialContext(ctx, "tcp4", up.String())
	if err != nil {
		return nil, err
	}
	defer c.Close()
	_ = c.SetDeadline(deadline)
	if err := writeTCPMessage(c, req); err != nil {
		return nil, err
	}
	resp, err := readTCPMessage(c)
	if err != nil {
		return nil, err
	}
	if !answersQuery(req, resp) {
		return nil, errors.New("the upstream answered another query")
	}
	return resp, nil
}

type hostResolvers struct {
	path string
	mu   sync.Mutex
	at   time.Time
	list []netip.AddrPort
}

func (r *hostResolvers) get() []netip.AddrPort {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.at.IsZero() && time.Since(r.at) < resolversFresh {
		return r.list
	}
	path := r.path
	if path == "" {
		path = resolvConfPath
	}
	r.at, r.list = time.Now(), resolversIn(path)
	return r.list
}

func resolversIn(path string) []netip.AddrPort {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []netip.AddrPort
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != "nameserver" {
			continue
		}
		if a, err := netip.ParseAddr(fields[1]); err == nil && a.Unmap().Is4() {
			out = append(out, netip.AddrPortFrom(a.Unmap(), dnsPort))
		}
	}
	return out
}
