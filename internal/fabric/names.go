package fabric

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/netip"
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
	namesFresh      = 3 * time.Minute
	tcpQueryTimeout = 10 * time.Second
	dnsPort         = 53
	mdnsPort        = 5353
	plainUDPSize    = 512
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

func udpSizeOf(p *dnsmessage.Parser) int {
	if p.SkipAllAnswers() != nil || p.SkipAllAuthorities() != nil {
		return plainUDPSize
	}
	for {
		h, err := p.AdditionalHeader()
		if err != nil {
			return plainUDPSize
		}
		if h.Type == dnsmessage.TypeOPT {
			return max(int(h.Class), plainUDPSize)
		}
		if p.SkipAdditional() != nil {
			return plainUDPSize
		}
	}
}

func answerQuery(req []byte, table nameTable, fresh, udp bool) []byte {
	var p dnsmessage.Parser
	h, err := p.Start(req)
	if err != nil || h.Response {
		return nil
	}
	questions, err := p.AllQuestions()
	if err != nil {
		return nil
	}
	limit := 0
	if udp {
		limit = udpSizeOf(&p)
	}
	if !fresh || h.OpCode != 0 || len(questions) != 1 || !inServiceDomain(questionName(questions[0])) {
		return reply(h, questions, dnsmessage.RCodeRefused, false, nil, limit)
	}
	q := questions[0]
	addresses, known := table[questionName(q)]
	if !known {
		return reply(h, questions, dnsmessage.RCodeNameError, true, nil, limit)
	}
	var answers []dnsmessage.Resource
	if q.Type == dnsmessage.TypeA || q.Type == dnsmessage.TypeALL {
		answers = aRecords(q.Name, addresses, dnsmessage.ClassINET, nameTTL)
	}
	return reply(h, questions, dnsmessage.RCodeSuccess, true, answers, limit)
}

func reply(h dnsmessage.Header, questions []dnsmessage.Question, code dnsmessage.RCode, authoritative bool, answers []dnsmessage.Resource, limit int) []byte {
	msg := dnsmessage.Message{
		Header: dnsmessage.Header{ID: h.ID, Response: true, OpCode: h.OpCode, Authoritative: authoritative,
			RecursionDesired: h.RecursionDesired, RCode: code},
		Questions: questions,
		Answers:   answers,
	}
	out, err := msg.Pack()
	if err != nil {
		return nil
	}
	if limit > 0 && len(out) > limit {
		msg.Header.Truncated, msg.Answers = true, nil
		if out, err = msg.Pack(); err != nil {
			return nil
		}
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
		class := dnsmessage.ClassINET | dnsmessage.Class(1<<15)
		if legacy {
			class = dnsmessage.ClassINET
		}
		asked = append(asked, dnsmessage.Question{Name: q.Name, Type: q.Type, Class: dnsmessage.ClassINET})
		answers = append(answers, aRecords(q.Name, addresses, class, nameTTL)...)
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
	addr       netip.Addr
	iface      string
	now        func() time.Time
	table      atomic.Pointer[nameTable]
	freshUntil atomic.Int64
	udp        *net.UDPConn
	tcp        *net.TCPListener
	mdns       *ipv4.PacketConn
	mdnsConn   net.PacketConn
	mdnsIndex  int
	log        *slog.Logger
	wg         sync.WaitGroup
	connMu     sync.Mutex
	conns      map[net.Conn]struct{}
	closed     bool
	upstreams  func() []netip.AddrPort
	slots      chan struct{}
	ctx        context.Context
	cancel     context.CancelFunc
}

func startNameServer(addr netip.Addr, port int, iface string, now func() time.Time, log *slog.Logger, upstreams func() []netip.AddrPort) (*nameServer, error) {
	s := &nameServer{addr: addr, iface: iface, now: now, log: log, conns: map[net.Conn]struct{}{}, upstreams: upstreams, slots: make(chan struct{}, forwardSlots)}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	empty := nameTable{}
	s.table.Store(&empty)
	udp, tcp, err := listenDNS(addr, port)
	if err != nil {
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

func listenDNS(addr netip.Addr, port int) (*net.UDPConn, *net.TCPListener, error) {
	tries := 1
	if port == 0 {
		tries = 20
	}
	var err error
	for i := range tries {
		if i%2 == 1 {
			var udp *net.UDPConn
			if udp, err = net.ListenUDP("udp4", net.UDPAddrFromAddrPort(netip.AddrPortFrom(addr, uint16(port)))); err != nil {
				continue
			}
			at := netip.AddrPortFrom(addr, uint16(udp.LocalAddr().(*net.UDPAddr).Port))
			var tcp *net.TCPListener
			if tcp, err = net.ListenTCP("tcp4", net.TCPAddrFromAddrPort(at)); err == nil {
				return udp, tcp, nil
			}
			udp.Close()
			continue
		}
		var tcp *net.TCPListener
		tcp, err = net.ListenTCP("tcp4", net.TCPAddrFromAddrPort(netip.AddrPortFrom(addr, uint16(port))))
		if err != nil {
			if port != 0 {
				return nil, nil, err
			}
			continue
		}
		at := netip.AddrPortFrom(addr, uint16(tcp.Addr().(*net.TCPAddr).Port))
		var udp *net.UDPConn
		if udp, err = net.ListenUDP("udp4", net.UDPAddrFromAddrPort(at)); err == nil {
			return udp, tcp, nil
		}
		tcp.Close()
	}
	return nil, nil, err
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

func (s *nameServer) set(t nameTable, freshUntil time.Time) {
	s.table.Store(&t)
	if freshUntil.IsZero() {
		s.freshUntil.Store(0)
		return
	}
	s.freshUntil.Store(freshUntil.UnixNano())
}

func (s *nameServer) names() (nameTable, bool) {
	until := s.freshUntil.Load()
	return *s.table.Load(), until != 0 && s.now().UnixNano() < until
}

func (s *nameServer) port() int { return s.udp.LocalAddr().(*net.UDPAddr).Port }

func (s *nameServer) close() {
	s.cancel()
	s.udp.Close()
	s.tcp.Close()
	if s.mdnsConn != nil {
		s.mdnsConn.Close()
	}
	s.connMu.Lock()
	s.closed = true
	for c := range s.conns {
		c.Close()
	}
	s.connMu.Unlock()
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
		if h, questions, limit, ok := forwardable(buf[:n]); ok && s.upstreams != nil {
			select {
			case s.slots <- struct{}{}:
				req := bytes.Clone(buf[:n])
				s.wg.Add(1)
				go func() {
					defer s.wg.Done()
					defer func() { <-s.slots }()
					if resp := s.forward(req, h, questions, limit); resp != nil {
						_, _ = s.udp.WriteToUDPAddrPort(resp, from)
					}
				}()
			default:
				if resp := reply(h, questions, dnsmessage.RCodeServerFailure, false, nil, limit); resp != nil {
					_, _ = s.udp.WriteToUDPAddrPort(resp, from)
				}
			}
			continue
		}
		table, fresh := s.names()
		if resp := answerQuery(buf[:n], table, fresh, true); resp != nil {
			_, _ = s.udp.WriteToUDPAddrPort(resp, from)
		}
	}
}

func (s *nameServer) track(c net.Conn) bool {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.closed {
		return false
	}
	s.conns[c] = struct{}{}
	s.wg.Add(1)
	return true
}

func (s *nameServer) untrack(c net.Conn) {
	s.connMu.Lock()
	delete(s.conns, c)
	s.connMu.Unlock()
	c.Close()
	s.wg.Done()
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
		if !s.track(c) {
			c.Close()
			return
		}
		go func() {
			defer s.untrack(c)
			for {
				_ = c.SetDeadline(time.Now().Add(tcpQueryTimeout))
				req, err := readTCPMessage(c)
				if err != nil {
					return
				}
				var resp []byte
				if h, questions, _, ok := forwardable(req); ok && s.upstreams != nil {
					select {
					case s.slots <- struct{}{}:
						resp = s.forward(req, h, questions, 0)
						<-s.slots
					default:
						resp = reply(h, questions, dnsmessage.RCodeServerFailure, false, nil, 0)
					}
				} else {
					table, fresh := s.names()
					resp = answerQuery(req, table, fresh, false)
				}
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
		table, fresh := s.names()
		if !fresh {
			continue
		}
		legacy := udp.Port != mdnsPort
		resp := answerMDNS(buf[:n], table, legacy)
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

func (m *Manager) namesFreshUntil() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.syncedAt.IsZero() {
		return time.Time{}
	}
	return m.syncedAt.Add(namesFresh)
}

func (m *Manager) serveNames(want map[netip.Addr]namesWanted) {
	for addr, s := range m.nameServers {
		if w, ok := want[addr]; !ok || w.iface != s.iface {
			s.close()
			delete(m.nameServers, addr)
			m.logger().Info("names on the service segment no longer answered here", "address", addr)
		}
	}
	fresh := m.namesFreshUntil()
	for addr, w := range want {
		s := m.nameServers[addr]
		if s == nil {
			port := m.NamesPort
			if port == 0 {
				port = dnsPort
			}
			started, err := startNameServer(addr, port, w.iface, m.now, m.logger(), m.resolvers.get)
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
			m.nameServers[addr] = s
			m.logger().Info("names on the service segment answered here", "address", addr, "interface", w.iface)
		}
		s.set(w.table, fresh)
	}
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
