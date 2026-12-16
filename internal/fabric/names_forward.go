package fabric

import (
	"bytes"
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
		resp, err := exchangeDNS(up, req, limit > 0)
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
	return len(resp) >= 12 && bytes.Equal(resp[:2], req[:2]) && resp[2]&0x80 != 0
}

func exchangeDNS(up netip.AddrPort, req []byte, udpFirst bool) ([]byte, error) {
	if udpFirst {
		resp, err := exchangeUDP(up, req)
		if err != nil {
			return nil, err
		}
		if resp[2]&0x02 == 0 {
			return resp, nil
		}
	}
	return exchangeTCP(up, req)
}

func exchangeUDP(up netip.AddrPort, req []byte) ([]byte, error) {
	c, err := net.DialUDP("udp4", nil, net.UDPAddrFromAddrPort(up))
	if err != nil {
		return nil, err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(forwardTimeout))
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

func exchangeTCP(up netip.AddrPort, req []byte) ([]byte, error) {
	d := net.Dialer{Timeout: forwardTimeout}
	c, err := d.Dial("tcp4", up.String())
	if err != nil {
		return nil, err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(2 * forwardTimeout))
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
