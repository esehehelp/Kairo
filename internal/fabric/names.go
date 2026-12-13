package fabric

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/dns/dnsmessage"
	"golang.org/x/net/ipv4"

	"kairo/internal/store"
)

const (
	nameTTL         = 5
	mdnsTTL         = 120
	forwardTimeout  = 3 * time.Second
	tcpQueryTimeout = 10 * time.Second
	dnsPort         = 53
	mdnsPort        = 5353
)

var mdnsGroup = netip.AddrFrom4([4]byte{224, 0, 0, 251})

type nameTable map[string][]netip.Addr

func tableOf(names map[string][]string) nameTable {
	t := nameTable{}
	for name, addresses := range names {
		key := strings.ToLower(strings.TrimSuffix(name, "."))
		for _, a := range addresses {
			if addr, err := netip.ParseAddr(a); err == nil && addr.Is4() {
				t[key] = append(t[key], addr)
			}
		}
	}
	return t
}

func inServiceDomain(name string) bool {
	return name == store.ServiceDomain || strings.HasSuffix(name, "."+store.ServiceDomain)
}

func questionName(q dnsmessage.Question) string {
	return strings.ToLower(strings.TrimSuffix(q.Name.String(), "."))
}

func aRecords(name dnsmessage.Name, addresses []netip.Addr, class dnsmessage.Class, ttl uint32) []dnsmessage.Resource {
	var out []dnsmessage.Resource
	for _, a := range addresses {
		out = append(out, dnsmessage.Resource{
			Header: dnsmessage.ResourceHeader{Name: name, Type: dnsmessage.TypeA, Class: class, TTL: ttl},
			Body:   &dnsmessage.AResource{A: a.As4()},
		})
	}
	return out
}

func answerQuery(req []byte, table nameTable, forward func([]byte) ([]byte, error)) []byte {
	var p dnsmessage.Parser
	h, err := p.Start(req)
	if err != nil || h.Response {
		return nil
	}
	questions, err := p.AllQuestions()
	if err != nil {
		return nil
	}
	if len(questions) != 1 || !inServiceDomain(questionName(questions[0])) {
		if resp, err := forward(req); err == nil {
			return resp
		}
		return reply(h, questions, dnsmessage.RCodeServerFailure, false, nil)
	}
	q := questions[0]
	addresses, known := table[questionName(q)]
	if !known {
		return reply(h, questions, dnsmessage.RCodeNameError, true, nil)
	}
	var answers []dnsmessage.Resource
	if q.Type == dnsmessage.TypeA || q.Type == dnsmessage.TypeALL {
		answers = aRecords(q.Name, addresses, dnsmessage.ClassINET, nameTTL)
	}
	return reply(h, questions, dnsmessage.RCodeSuccess, true, answers)
}

func reply(h dnsmessage.Header, questions []dnsmessage.Question, code dnsmessage.RCode, authoritative bool, answers []dnsmessage.Resource) []byte {
	msg := dnsmessage.Message{
		Header: dnsmessage.Header{ID: h.ID, Response: true, OpCode: h.OpCode, Authoritative: authoritative,
			RecursionDesired: h.RecursionDesired, RecursionAvailable: true, RCode: code},
		Questions: questions,
		Answers:   answers,
	}
	out, err := msg.Pack()
	if err != nil {
		return nil
	}
	return out
}

func answerMDNS(req []byte, table nameTable, legacy bool) []byte {
	var p dnsmessage.Parser
	h, err := p.Start(req)
	if err != nil || h.Response || h.OpCode != 0 {
		return nil
	}
	questions, err := p.AllQuestions()
	if err != nil {
		return nil
	}
	var answers []dnsmessage.Resource
	var asked []dnsmessage.Question
	for _, q := range questions {
		name := questionName(q)
		if !inServiceDomain(name) || (q.Type != dnsmessage.TypeA && q.Type != dnsmessage.TypeALL) {
			continue
		}
		addresses, known := table[name]
		if !known {
			continue
		}
		class, ttl := dnsmessage.ClassINET|dnsmessage.Class(1<<15), uint32(mdnsTTL)
		if legacy {
			class, ttl = dnsmessage.ClassINET, nameTTL
		}
		asked = append(asked, dnsmessage.Question{Name: q.Name, Type: q.Type, Class: dnsmessage.ClassINET})
		answers = append(answers, aRecords(q.Name, addresses, class, ttl)...)
	}
	if len(answers) == 0 {
		return nil
	}
	msg := dnsmessage.Message{Header: dnsmessage.Header{Response: true, Authoritative: true}, Answers: answers}
	if legacy {
		msg.Header.ID = h.ID
		msg.Questions = asked
	}
	out, err := msg.Pack()
	if err != nil {
		return nil
	}
	return out
}

func hostResolvers(path string, self netip.Addr) []string {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	var out []string
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		fields := strings.Fields(scan.Text())
		if len(fields) < 2 || fields[0] != "nameserver" {
			continue
		}
		a, err := netip.ParseAddr(fields[1])
		if err != nil || a == self {
			continue
		}
		out = append(out, netip.AddrPortFrom(a, dnsPort).String())
	}
	return out
}

func forwardUDP(upstream []string) func([]byte) ([]byte, error) {
	return func(req []byte) ([]byte, error) {
		var last error = errors.New("no resolver to forward to")
		for _, u := range upstream {
			c, err := net.DialTimeout("udp", u, forwardTimeout)
			if err != nil {
				last = err
				continue
			}
			_ = c.SetDeadline(time.Now().Add(forwardTimeout))
			if _, err = c.Write(req); err == nil {
				buf := make([]byte, 65535)
				var n int
				if n, err = c.Read(buf); err == nil {
					c.Close()
					return buf[:n], nil
				}
			}
			c.Close()
			last = err
		}
		return nil, last
	}
}

func forwardTCP(upstream []string) func([]byte) ([]byte, error) {
	return func(req []byte) ([]byte, error) {
		var last error = errors.New("no resolver to forward to")
		for _, u := range upstream {
			c, err := net.DialTimeout("tcp", u, forwardTimeout)
			if err != nil {
				last = err
				continue
			}
			_ = c.SetDeadline(time.Now().Add(forwardTimeout))
			resp, err := exchangeTCP(c, req)
			c.Close()
			if err == nil {
				return resp, nil
			}
			last = err
		}
		return nil, last
	}
}

func exchangeTCP(c net.Conn, req []byte) ([]byte, error) {
	if err := writeTCPMessage(c, req); err != nil {
		return nil, err
	}
	return readTCPMessage(c)
}

func writeTCPMessage(w io.Writer, msg []byte) error {
	out := make([]byte, 2+len(msg))
	binary.BigEndian.PutUint16(out, uint16(len(msg)))
	copy(out[2:], msg)
	_, err := w.Write(out)
	return err
}

func readTCPMessage(r io.Reader) ([]byte, error) {
	var size [2]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return nil, err
	}
	msg := make([]byte, binary.BigEndian.Uint16(size[:]))
	_, err := io.ReadFull(r, msg)
	return msg, err
}

type nameServer struct {
	addr      netip.Addr
	iface     string
	upstream  []string
	table     atomic.Pointer[nameTable]
	udp       *net.UDPConn
	tcp       *net.TCPListener
	mdns      *ipv4.PacketConn
	mdnsConn  net.PacketConn
	mdnsIndex int
	log       *slog.Logger
	wg        sync.WaitGroup
}

func startNameServer(addr netip.Addr, port int, iface string, upstream []string, log *slog.Logger) (*nameServer, error) {
	s := &nameServer{addr: addr, upstream: upstream, log: log}
	empty := nameTable{}
	s.table.Store(&empty)
	at := netip.AddrPortFrom(addr, uint16(port))
	udp, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(at))
	if err != nil {
		return nil, err
	}
	at = netip.AddrPortFrom(addr, uint16(udp.LocalAddr().(*net.UDPAddr).Port))
	tcp, err := net.ListenTCP("tcp4", net.TCPAddrFromAddrPort(at))
	if err != nil {
		udp.Close()
		return nil, err
	}
	s.udp, s.tcp = udp, tcp
	if iface != "" {
		if err := s.listenMDNS(iface); err != nil {
			log.Warn("names on the service segment are not answered over mDNS", "interface", iface, "error", err)
		}
	}
	s.wg.Add(2)
	go s.serveUDP()
	go s.serveTCP()
	if s.mdns != nil {
		s.wg.Add(1)
		go s.serveMDNS()
	}
	return s, nil
}

func (s *nameServer) listenMDNS(iface string) error {
	ifi, err := net.InterfaceByName(iface)
	if err != nil {
		return err
	}
	var lc net.ListenConfig
	lc.Control = reuseAddress
	conn, err := lc.ListenPacket(context.Background(), "udp4", netip.AddrPortFrom(netip.IPv4Unspecified(), mdnsPort).String())
	if err != nil {
		return err
	}
	p := ipv4.NewPacketConn(conn)
	group := &net.UDPAddr{IP: net.IP(mdnsGroup.AsSlice())}
	if err := p.JoinGroup(ifi, group); err != nil {
		conn.Close()
		return err
	}
	if err := p.SetMulticastInterface(ifi); err != nil {
		conn.Close()
		return err
	}
	_ = p.SetMulticastTTL(255)
	_ = p.SetControlMessage(ipv4.FlagInterface, true)
	s.mdns, s.mdnsConn = p, conn
	s.mdnsIndex = ifi.Index
	return nil
}

func (s *nameServer) set(t nameTable) { s.table.Store(&t) }

func (s *nameServer) names() nameTable { return *s.table.Load() }

func (s *nameServer) port() int { return s.udp.LocalAddr().(*net.UDPAddr).Port }

func (s *nameServer) close() {
	s.udp.Close()
	s.tcp.Close()
	if s.mdnsConn != nil {
		s.mdnsConn.Close()
	}
	s.wg.Wait()
}

func (s *nameServer) serveUDP() {
	defer s.wg.Done()
	buf := make([]byte, 65535)
	for {
		n, from, err := s.udp.ReadFromUDPAddrPort(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		req := append([]byte(nil), buf[:n]...)
		go func() {
			if resp := answerQuery(req, s.names(), forwardUDP(s.upstream)); resp != nil {
				_, _ = s.udp.WriteToUDPAddrPort(resp, from)
			}
		}()
	}
}

func (s *nameServer) serveTCP() {
	defer s.wg.Done()
	for {
		c, err := s.tcp.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		go func() {
			defer c.Close()
			for {
				_ = c.SetDeadline(time.Now().Add(tcpQueryTimeout))
				req, err := readTCPMessage(c)
				if err != nil {
					return
				}
				resp := answerQuery(req, s.names(), forwardTCP(s.upstream))
				if resp == nil || writeTCPMessage(c, resp) != nil {
					return
				}
			}
		}()
	}
}

func (s *nameServer) serveMDNS() {
	defer s.wg.Done()
	buf := make([]byte, 9000)
	group := &net.UDPAddr{IP: net.IP(mdnsGroup.AsSlice()), Port: mdnsPort}
	for {
		n, cm, from, err := s.mdns.ReadFrom(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if cm != nil && cm.IfIndex != s.mdnsIndex {
			continue
		}
		udp, ok := from.(*net.UDPAddr)
		if !ok {
			continue
		}
		legacy := udp.Port != mdnsPort
		resp := answerMDNS(buf[:n], s.names(), legacy)
		if resp == nil {
			continue
		}
		to := net.Addr(group)
		if legacy {
			to = udp
		}
		_, _ = s.mdns.WriteTo(resp, nil, to)
	}
}

type namesWanted struct {
	iface string
	table nameTable
}

func (m *Manager) serveNames(want map[netip.Addr]namesWanted) {
	for addr, s := range m.nameServers {
		if w, ok := want[addr]; !ok || w.iface != s.iface {
			s.close()
			delete(m.nameServers, addr)
			m.logger().Info("names on the service segment no longer answered here", "address", addr)
		}
	}
	for addr, w := range want {
		s := m.nameServers[addr]
		if s == nil {
			port := m.NamesPort
			if port == 0 {
				port = dnsPort
			}
			started, err := startNameServer(addr, port, w.iface, hostResolvers(m.resolvConf(), addr), m.logger())
			if err != nil {
				if m.namesFailed[addr] != err.Error() {
					m.logger().Warn("names on the service segment not answered here (tried again at each sync)", "address", addr, "error", err)
				}
				if m.namesFailed == nil {
					m.namesFailed = map[netip.Addr]string{}
				}
				m.namesFailed[addr] = err.Error()
				continue
			}
			delete(m.namesFailed, addr)
			if m.nameServers == nil {
				m.nameServers = map[netip.Addr]*nameServer{}
			}
			s = started
			s.iface = w.iface
			m.nameServers[addr] = s
			m.logger().Info("names on the service segment answered here", "address", addr, "interface", w.iface, "forwarded_to", s.upstream)
		}
		s.set(w.table)
	}
}

func (m *Manager) resolvConf() string {
	if m.ResolvConf != "" {
		return m.ResolvConf
	}
	return "/etc/resolv.conf"
}

func (m *Manager) ServesNames(address string) bool {
	a, err := netip.ParseAddr(address)
	if err != nil {
		return false
	}
	m.segMu.Lock()
	defer m.segMu.Unlock()
	_, ok := m.nameServers[a]
	return ok
}
