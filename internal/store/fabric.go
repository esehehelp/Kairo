package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"kairo/internal/store/dbtx"
	"math"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
)

var ErrFabric = errors.New("fabric")

const maxFabricEndpoints = 8

type FabricSelf struct {
	PublicKey  string              `json:"public_key"`
	ListenPort int                 `json:"listen_port"`
	Endpoints  []string            `json:"endpoints"`
	ProbePort  int                 `json:"probe_port,omitempty"`
	RelayFrom  int                 `json:"relay_from,omitempty"`
	RelayTo    int                 `json:"relay_to,omitempty"`
	Routing    bool                `json:"routing,omitempty"`
	Metered    bool                `json:"metered,omitempty"`
	Reflexive  []string            `json:"reflexive,omitempty"`
	Egress     *FabricEgress       `json:"egress,omitempty"`
	DataLinks  []FabricDataLinkEnd `json:"data_links,omitempty"`
}

type FabricEgress struct {
	Ready   bool   `json:"ready"`
	Problem string `json:"problem,omitempty"`
}

type FabricNode struct {
	NodeID        string   `json:"node_id"`
	Address       string   `json:"address"`
	PublicKey     string   `json:"public_key,omitempty"`
	ListenPort    int      `json:"listen_port,omitempty"`
	Endpoints     []string `json:"endpoints"`
	ProbePort     int      `json:"probe_port,omitempty"`
	RelayEndpoint string   `json:"relay_endpoint,omitempty"`
	Reflexive     []string `json:"reflexive,omitempty"`
	UpdatedAt     string   `json:"updated_at"`
}

type FabricRelay struct {
	A     string `json:"a"`
	B     string `json:"b"`
	PortA int    `json:"port_a"`
	PortB int    `json:"port_b"`
	HostA string `json:"host_a,omitempty"`
	HostB string `json:"host_b,omitempty"`
}

type FabricView struct {
	Address    string           `json:"address"`
	Prefix     string           `json:"prefix"`
	Peers      []FabricNode     `json:"peers"`
	Relays     []FabricRelay    `json:"relays,omitempty"`
	Routing    *FabricRouting   `json:"routing,omitempty"`
	Segments   []FabricSegment  `json:"segments,omitempty"`
	Measure    []FabricMeasure  `json:"measure,omitempty"`
	Stun       []string         `json:"stun,omitempty"`
	Management string           `json:"management,omitempty"`
	Egress     string           `json:"egress,omitempty"`
	Problems   []string         `json:"problems,omitempty"`
	DataLinks  []FabricDataLink `json:"data_links,omitempty"`
}

const maxFabricReflexive = 2

func globalAddrPort(s string) (netip.AddrPort, bool) {
	ap, err := netip.ParseAddrPort(s)
	if err != nil || ap.Port() == 0 {
		return netip.AddrPort{}, false
	}
	a := ap.Addr()
	return ap, a.Is4() && a.IsGlobalUnicast() && !a.IsPrivate() && !netip.MustParsePrefix("100.64.0.0/10").Contains(a)
}

func fabricSite(reflexive []string) netip.Addr {
	for _, r := range reflexive {
		if ap, ok := globalAddrPort(r); ok {
			return ap.Addr()
		}
	}
	return netip.Addr{}
}

func reachableFromElsewhere(endpoint string) bool {
	host, port, err := net.SplitHostPort(endpoint)
	if err != nil {
		return false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return true
	}
	_, ok := globalAddrPort(netip.AddrPortFrom(addr, 1).String())
	return ok && port != ""
}

func ParseFabricPrefix(s string) (netip.Prefix, error) {
	p, err := netip.ParsePrefix(s)
	if err != nil || !p.Addr().Is4() || p.Bits() > 30 || p.Masked() != p {
		return netip.Prefix{}, fmt.Errorf("%w: prefix %q: an IPv4 network (a.b.c.d/n, n at most 30)", ErrFabric, s)
	}
	return p, nil
}

func checkFabricSelf(self FabricSelf) error {
	key, err := base64.StdEncoding.DecodeString(self.PublicKey)
	if err != nil || len(key) != 32 {
		return fmt.Errorf("%w: public key: 32 bytes of base64", ErrFabric)
	}
	if self.ListenPort < 1 || self.ListenPort > 65535 {
		return fmt.Errorf("%w: listen port %d", ErrFabric, self.ListenPort)
	}
	if self.ProbePort < 0 || self.ProbePort > 65535 {
		return fmt.Errorf("%w: probe port %d", ErrFabric, self.ProbePort)
	}
	if self.RelayFrom != 0 || self.RelayTo != 0 {
		if self.RelayFrom < 1024 || self.RelayTo > 65535 || self.RelayFrom+1 > self.RelayTo {
			return fmt.Errorf("%w: relay ports %d-%d (two or more, from 1024)", ErrFabric, self.RelayFrom, self.RelayTo)
		}
	}
	if len(self.Endpoints) > maxFabricEndpoints {
		return fmt.Errorf("%w: %d endpoints, at most %d", ErrFabric, len(self.Endpoints), maxFabricEndpoints)
	}
	if len(self.Reflexive) > maxFabricReflexive {
		return fmt.Errorf("%w: %d reflexive endpoints, at most %d", ErrFabric, len(self.Reflexive), maxFabricReflexive)
	}
	for _, r := range self.Reflexive {
		if _, ok := globalAddrPort(r); !ok {
			return fmt.Errorf("%w: reflexive endpoint %q: a global IPv4 address and port, as a STUN server saw it", ErrFabric, r)
		}
	}
	for _, e := range self.Endpoints {
		host, port, err := net.SplitHostPort(e)
		n, perr := strconv.Atoi(port)
		if err != nil || host == "" || perr != nil || n < 1 || n > 65535 {
			return fmt.Errorf("%w: endpoint %q: host:port", ErrFabric, e)
		}
	}
	return nil
}

func (s *Store) SyncFabric(ctx context.Context, nodeID string, plan FabricPlan, self FabricSelf) (FabricView, error) {
	var out FabricView
	reported := now()
	err := dbtx.ReadFirst(ctx, s.db, func(tx *sql.Tx) (err error) {
		out, err = s.syncFabricTx(ctx, tx, nodeID, plan, self)
		return err
	})
	if err == nil {
		ready, problem := false, ""
		if self.Egress != nil {
			ready, problem = self.Egress.Ready, self.Egress.Problem
		}
		_, err = s.execUnlocked(ctx, `UPDATE fabric_nodes SET egress_reported_at=$2 WHERE node_id=$1 AND egress=$3 AND egress_ready=$4 AND egress_problem IS NOT DISTINCT FROM NULLIF($5,'')
			AND (egress_reported_at IS NULL OR egress_reported_at::timestamptz<$2::text::timestamptz)`, nodeID, reported, self.Egress != nil, ready, problem)
	}
	return out, err
}

func (s *Store) syncFabricTx(ctx context.Context, tx *sql.Tx, nodeID string, plan FabricPlan, self FabricSelf) (FabricView, error) {
	plan = plan.withDefaults()
	prefix := plan.Prefix
	p, err := ParseFabricPrefix(prefix)
	if err != nil {
		return FabricView{}, err
	}
	if err := checkFabricSelf(self); err != nil {
		return FabricView{}, err
	}
	if err := checkFabricDataLinks(nodeID, self.DataLinks); err != nil {
		return FabricView{}, err
	}
	endpoints, err := json.Marshal(append([]string{}, self.Endpoints...))
	if err != nil {
		return FabricView{}, err
	}
	reflexive, err := json.Marshal(append([]string{}, self.Reflexive...))
	if err != nil {
		return FabricView{}, err
	}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM nodes WHERE id=$1)`, nodeID).Scan(&exists); err != nil {
		return FabricView{}, err
	}
	if !exists {
		return FabricView{}, fmt.Errorf("%w: node %s", ErrNotFound, nodeID)
	}
	t := now()
	var address string
	err = tx.QueryRowContext(ctx, `SELECT address FROM fabric_nodes WHERE node_id=$1`, nodeID).Scan(&address)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if address, err = freeFabricAddressTx(ctx, tx, p); err != nil {
			return FabricView{}, err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_nodes(node_id,address,public_key,listen_port,endpoints_json,probe_port,relay_from,relay_to,routing,metered,created_at,updated_at,reflexive_json) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
			nodeID, address, self.PublicKey, self.ListenPort, string(endpoints), nullablePort(self.ProbePort), nullablePort(self.RelayFrom), nullablePort(self.RelayTo), self.Routing, self.Metered, t, t, string(reflexive)); err != nil {
			return FabricView{}, err
		}
		if err := appendCoordinationEventTx(ctx, tx, "fabric_joined", nil, "node", nodeID, nil, map[string]any{"address": address}); err != nil {
			return FabricView{}, err
		}
	case err != nil:
		return FabricView{}, err
	default:
		if a, perr := netip.ParseAddr(address); perr != nil || !p.Contains(a) {
			return FabricView{}, fmt.Errorf("%w: node %s has address %s, outside the fabric's prefix %s (a node's address is never changed)", ErrFabric, nodeID, address, prefix)
		}
		var wasEndpoints string
		var wasPort sql.NullInt64
		if err := tx.QueryRowContext(ctx, `SELECT endpoints_json,listen_port FROM fabric_nodes WHERE node_id=$1`, nodeID).Scan(&wasEndpoints, &wasPort); err != nil {
			return FabricView{}, err
		}
		if wasEndpoints != string(endpoints) || int(wasPort.Int64) != self.ListenPort {
			if err := unrelayTx(ctx, tx, `node_a=$1 OR node_b=$1`, nodeID); err != nil {
				return FabricView{}, err
			}
		}
		var changed bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fabric_nodes WHERE node_id=$5
			AND (public_key IS DISTINCT FROM $1 OR listen_port IS DISTINCT FROM $2 OR endpoints_json<>$3 OR probe_port IS DISTINCT FROM $4
			OR relay_from IS DISTINCT FROM $6 OR relay_to IS DISTINCT FROM $7 OR routing<>$8 OR metered<>$9 OR reflexive_json<>$10))`,
			self.PublicKey, self.ListenPort, string(endpoints), nullablePort(self.ProbePort), nodeID, nullablePort(self.RelayFrom), nullablePort(self.RelayTo), self.Routing, self.Metered, string(reflexive)).Scan(&changed); err != nil {
			return FabricView{}, err
		}
		if changed {
			if _, err := tx.ExecContext(ctx, `UPDATE fabric_nodes SET public_key=$1,listen_port=$2,endpoints_json=$3,probe_port=$6,relay_from=$7,relay_to=$8,routing=$9,metered=$10,reflexive_json=$11,updated_at=$4 WHERE node_id=$5`,
				self.PublicKey, self.ListenPort, string(endpoints), t, nodeID, nullablePort(self.ProbePort), nullablePort(self.RelayFrom), nullablePort(self.RelayTo), self.Routing, self.Metered, string(reflexive)); err != nil {
				return FabricView{}, err
			}
		}
	}
	egressReady, egressProblem := false, ""
	if self.Egress != nil {
		egressReady, egressProblem = self.Egress.Ready, self.Egress.Problem
	}
	var egressChanged bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fabric_nodes WHERE node_id=$1 AND (egress IS DISTINCT FROM $2 OR egress_ready IS DISTINCT FROM $3 OR egress_problem IS DISTINCT FROM NULLIF($4,'')))`,
		nodeID, self.Egress != nil, egressReady, egressProblem).Scan(&egressChanged); err != nil {
		return FabricView{}, err
	}
	if egressChanged {
		if _, err := tx.ExecContext(ctx, `UPDATE fabric_nodes SET egress=$2,egress_ready=$3,egress_problem=NULLIF($4,''),egress_reported_at=$5 WHERE node_id=$1`,
			nodeID, self.Egress != nil, egressReady, egressProblem, t); err != nil {
			return FabricView{}, err
		}
	}
	view := FabricView{Address: address, Prefix: p.String(), Peers: []FabricNode{}, Stun: plan.Stun}
	err = eachRow(ctx, tx, `SELECT f.node_id,f.address,f.public_key,f.listen_port,f.endpoints_json,f.probe_port,f.updated_at,f.reflexive_json FROM fabric_nodes f JOIN nodes n ON n.id=f.node_id
		WHERE f.node_id<>$1 AND n.enabled AND f.public_key IS NOT NULL ORDER BY f.node_id`, []any{nodeID}, func(rows *sql.Rows) error {
		peer, err := scanFabricNode(rows)
		if err != nil {
			return err
		}
		view.Peers = append(view.Peers, peer)
		return nil
	})
	if err != nil {
		return FabricView{}, err
	}
	site := fabricSite(self.Reflexive)
	for i := range view.Peers {
		if err := peerPathsTx(ctx, tx, nodeID, &view.Peers[i]); err != nil {
			return FabricView{}, err
		}
		if theirs := fabricSite(view.Peers[i].Reflexive); site.IsValid() && theirs.IsValid() && theirs != site {
			view.Peers[i].Endpoints = slices.DeleteFunc(view.Peers[i].Endpoints, func(e string) bool { return !reachableFromElsewhere(e) })
		}
	}
	if view.Relays, err = relaysOfTx(ctx, tx, nodeID); err != nil {
		return FabricView{}, err
	}
	if view.Routing, err = routingTx(ctx, tx, nodeID, plan); err != nil {
		return FabricView{}, err
	}
	if view.Routing != nil && len(view.Routing.missing) > 0 {
		view.Problems = append(view.Problems, fmt.Sprintf("fabric.reflectors: %s are not routing nodes on the fabric", strings.Join(view.Routing.missing, ", ")))
	}
	if view.Routing != nil {
		seg, err := serviceSegmentTx(ctx, tx, plan.SegmentPrefix, nodeID)
		if err != nil {
			return FabricView{}, err
		}
		if seg != nil {
			if _, err = serviceAddressTx(ctx, tx, *seg, "host", nodeID, nodeID); err != nil {
				return FabricView{}, err
			}
			if self.Egress != nil {
				if view.Egress, err = serviceAddressTx(ctx, tx, *seg, "egress", nodeID, nodeID); err != nil {
					return FabricView{}, err
				}
			}
		}
	}
	if view.Routing != nil {
		if err = dropUndeclaredNetworksTx(ctx, tx, plan.Networks); err != nil {
			return FabricView{}, err
		}
		for _, n := range plan.Networks {
			err := declaredNetworkTx(ctx, tx, n, nodeID)
			if errors.Is(err, ErrFabric) {
				view.Problems = append(view.Problems, err.Error())
				continue
			}
			if err != nil {
				return FabricView{}, err
			}
		}
		if view.Segments, err = segmentsOfTx(ctx, tx, nodeID); err != nil {
			return FabricView{}, err
		}
		for i := range view.Segments {
			if view.Segments[i].Purpose == "service" {
				if view.Segments[i].Names, err = serviceNamesTx(ctx, tx, view.Segments[i].VNI); err != nil {
					return FabricView{}, err
				}
				if mode := ServicePolicyMode(plan.ServicePolicy); mode != ServicePolicyOff {
					if view.Segments[i].Policy, err = servicePolicyTx(ctx, tx, view.Segments[i].VNI, nodeID, mode); err != nil {
						return FabricView{}, err
					}
				}
			}
		}
	}
	if view.Measure, err = measureRequestsTx(ctx, tx, nodeID); err != nil {
		return FabricView{}, err
	}
	if member, _ := networkAddressTx(ctx, tx, ManagementNetwork, nodeID); member != "" {
		if view.Management, err = networkAddressTx(ctx, tx, ManagementNetwork, plan.DaemonNode); err != nil {
			return FabricView{}, err
		}
	}
	if err := recordFabricDataLinksTx(ctx, tx, nodeID, self.DataLinks, t); err != nil {
		return FabricView{}, err
	}
	if view.DataLinks, err = fabricDataLinksViewTx(ctx, tx, nodeID, self.DataLinks); err != nil {
		return FabricView{}, err
	}
	return view, nil
}

const observedFresh = 10 * time.Minute

func peerPathsTx(ctx context.Context, tx *sql.Tx, self string, peer *FabricNode) error {
	have := map[string]bool{}
	for _, e := range peer.Endpoints {
		have[e] = true
	}
	since := time.Now().Add(-observedFresh).UTC().Format(time.RFC3339Nano)
	err := eachRow(ctx, tx, `SELECT DISTINCT endpoint FROM fabric_links WHERE dst_node=$1 AND src_node<>$2 AND path='direct' AND endpoint<>''
		AND handshake_at IS NOT NULL AND handshake_at::timestamptz>$3::timestamptz ORDER BY endpoint`, []any{peer.NodeID, self, since}, func(rows *sql.Rows) error {
		var e string
		if err := rows.Scan(&e); err != nil {
			return err
		}
		if !have[e] && len(peer.Endpoints) < maxFabricEndpoints {
			have[e] = true
			peer.Endpoints = append(peer.Endpoints, e)
		}
		return nil
	})
	if err != nil {
		return err
	}
	a, b := self, peer.NodeID
	if b < a {
		a, b = b, a
	}
	var relay string
	var portA, portB int
	err = tx.QueryRowContext(ctx, `SELECT relay_node,port_a,port_b FROM fabric_relays WHERE node_a=$1 AND node_b=$2`, a, b).Scan(&relay, &portA, &portB)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var endpoints string
	if err := tx.QueryRowContext(ctx, `SELECT endpoints_json FROM fabric_nodes WHERE node_id=$1`, relay).Scan(&endpoints); err != nil {
		return err
	}
	var relayEndpoints []string
	if err := json.Unmarshal([]byte(endpoints), &relayEndpoints); err != nil || len(relayEndpoints) == 0 {
		return err
	}
	host, _, err := net.SplitHostPort(relayEndpoints[0])
	if err != nil {
		return nil
	}
	port := portA
	if self == b {
		port = portB
	}
	peer.RelayEndpoint = net.JoinHostPort(host, strconv.Itoa(port))
	return nil
}

func relaysOfTx(ctx context.Context, tx *sql.Tx, node string) ([]FabricRelay, error) {
	var out []FabricRelay
	err := eachRow(ctx, tx, `SELECT r.node_a,r.node_b,r.port_a,r.port_b,
		COALESCE((SELECT endpoint FROM fabric_links WHERE src_node=$1 AND dst_node=r.node_a),''),COALESCE((SELECT endpoint FROM fabric_links WHERE src_node=$1 AND dst_node=r.node_b),'')
		FROM fabric_relays r WHERE r.relay_node=$1 ORDER BY r.node_a,r.node_b`, []any{node}, func(rows *sql.Rows) error {
		var r FabricRelay
		var ea, eb string
		if err := rows.Scan(&r.A, &r.B, &r.PortA, &r.PortB, &ea, &eb); err != nil {
			return err
		}
		if h, _, err := net.SplitHostPort(ea); err == nil {
			r.HostA = h
		}
		if h, _, err := net.SplitHostPort(eb); err == nil {
			r.HostB = h
		}
		out = append(out, r)
		return nil
	})
	return out, err
}

func freeFabricAddressTx(ctx context.Context, tx *sql.Tx, p netip.Prefix) (string, error) {
	taken := map[string]bool{}
	err := eachRow(ctx, tx, `SELECT address FROM fabric_nodes`, nil, func(rows *sql.Rows) error {
		var a string
		if err := rows.Scan(&a); err != nil {
			return err
		}
		taken[a] = true
		return nil
	})
	if err != nil {
		return "", err
	}
	for a := p.Addr().Next(); p.Contains(a.Next()); a = a.Next() {
		if !taken[a.String()] {
			return a.String(), nil
		}
	}
	return "", fmt.Errorf("%w: no address left in %s", ErrFabric, p)
}

func scanFabricNode(rows *sql.Rows) (FabricNode, error) {
	var n FabricNode
	var key sql.NullString
	var port sql.NullInt64
	var endpoints, reflexive string
	var probe sql.NullInt64
	if err := rows.Scan(&n.NodeID, &n.Address, &key, &port, &endpoints, &probe, &n.UpdatedAt, &reflexive); err != nil {
		return n, err
	}
	n.PublicKey, n.ListenPort, n.ProbePort = key.String, int(port.Int64), int(probe.Int64)
	if err := json.Unmarshal([]byte(endpoints), &n.Endpoints); err != nil {
		return n, err
	}
	if err := json.Unmarshal([]byte(reflexive), &n.Reflexive); err != nil {
		return n, err
	}
	if len(n.Reflexive) == 0 {
		n.Reflexive = nil
	}
	return n, nil
}

func (s *Store) FabricNodes(ctx context.Context) ([]FabricNode, error) {
	out := []FabricNode{}
	err := eachRow(ctx, s.db, `SELECT node_id,address,public_key,listen_port,endpoints_json,probe_port,updated_at,reflexive_json FROM fabric_nodes ORDER BY node_id`, nil, func(rows *sql.Rows) error {
		n, err := scanFabricNode(rows)
		if err != nil {
			return err
		}
		out = append(out, n)
		return nil
	})
	return out, err
}

func nullablePort(p int) any {
	if p == 0 {
		return nil
	}
	return p
}

const (
	FabricPathDirect = "direct"
	FabricPathRelay  = "relay"
)

const minBandwidthSample = 4 << 20

type FabricPeerSeen struct {
	Node        string   `json:"node"`
	Path        string   `json:"path"`
	Endpoint    string   `json:"endpoint,omitempty"`
	HandshakeAt string   `json:"handshake_at,omitempty"`
	RTTMillis   *float64 `json:"rtt_ms,omitempty"`
}

type FabricReceived struct {
	From    string  `json:"from"`
	Bytes   int64   `json:"bytes"`
	Seconds float64 `json:"seconds"`
}

type FabricLinksReport struct {
	Sent         []FabricReceived `json:"sent,omitempty"`
	Peers        []FabricPeerSeen `json:"peers"`
	Received     []FabricReceived `json:"received,omitempty"`
	ServiceFlows []ServiceFlow    `json:"service_flows,omitempty"`
	LANFlows     []LANFlow        `json:"lan_flows,omitempty"`
}

const fabricClockSkew = 5 * time.Minute

func (r FabricLinksReport) check(now time.Time) error {
	for _, p := range r.Peers {
		if p.HandshakeAt != "" {
			at, err := time.Parse(time.RFC3339Nano, p.HandshakeAt)
			if err != nil {
				return fmt.Errorf("%w: handshake_at %q to %s: %v", ErrFabric, p.HandshakeAt, p.Node, err)
			}
			if at.After(now.Add(fabricClockSkew)) {
				return fmt.Errorf("%w: handshake_at %s to %s is ahead of the daemon's clock", ErrFabric, p.HandshakeAt, p.Node)
			}
		}
		if p.Endpoint != "" {
			if _, err := netip.ParseAddrPort(p.Endpoint); err != nil {
				return fmt.Errorf("%w: endpoint %q to %s: %v", ErrFabric, p.Endpoint, p.Node, err)
			}
		}
		if p.RTTMillis != nil && (math.IsNaN(*p.RTTMillis) || math.IsInf(*p.RTTMillis, 0) || *p.RTTMillis > 60_000) {
			return fmt.Errorf("%w: rtt_ms %v to %s", ErrFabric, *p.RTTMillis, p.Node)
		}
	}
	for _, x := range append(append([]FabricReceived{}, r.Received...), r.Sent...) {
		if x.Bytes < 0 || math.IsNaN(x.Seconds) || math.IsInf(x.Seconds, 0) || x.Seconds < 0 || x.Seconds > 86400 {
			return fmt.Errorf("%w: a transfer of %d bytes in %v s with %s", ErrFabric, x.Bytes, x.Seconds, x.From)
		}
	}
	return nil
}

type FabricLink struct {
	Src            string   `json:"src"`
	Dst            string   `json:"dst"`
	Path           string   `json:"path"`
	Endpoint       string   `json:"endpoint,omitempty"`
	HandshakeAt    *string  `json:"handshake_at,omitempty"`
	RTTMillis      *float64 `json:"rtt_ms,omitempty"`
	RTTAt          *string  `json:"rtt_at,omitempty"`
	BytesPerSecond *float64 `json:"bytes_per_second,omitempty"`
	BandwidthAt    *string  `json:"bandwidth_at,omitempty"`
	UpdatedAt      string   `json:"updated_at"`
}

func (s *Store) RecordFabricLinks(ctx context.Context, nodeID string, report FabricLinksReport) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := report.check(time.Now()); err != nil {
		return err
	}
	t := now()
	if err := unrelayTx(ctx, tx, `created_at::timestamptz<$1::timestamptz`, time.Now().Add(-relayTried).UTC().Format(time.RFC3339Nano)); err != nil {
		return err
	}
	if err := s.recordServiceFlowsTx(ctx, tx, nodeID, report.ServiceFlows, t); err != nil {
		return err
	}
	if err := recordLANFlowsTx(ctx, tx, nodeID, report.LANFlows, t); err != nil {
		return err
	}
	if err := s.pruneFlowsTx(ctx, tx); err != nil {
		return err
	}
	known := func(node string) (bool, error) {
		var ok bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fabric_nodes WHERE node_id=$1)`, node).Scan(&ok)
		return ok, err
	}
	for _, p := range report.Peers {
		if p.Path != FabricPathDirect && p.Path != FabricPathRelay {
			return fmt.Errorf("%w: path %q to %s", ErrFabric, p.Path, p.Node)
		}
		if ok, err := known(p.Node); err != nil {
			return err
		} else if !ok || p.Node == nodeID {
			continue
		}
		var before sql.NullString
		var had bool
		if err := tx.QueryRowContext(ctx, `SELECT handshake_at,true FROM fabric_links WHERE src_node=$1 AND dst_node=$2`, nodeID, p.Node).Scan(&before, &had); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if had && !freshHandshake(before.String) && !freshHandshake(p.HandshakeAt) {
			if err := relayPairTx(ctx, tx, nodeID, p.Node); err != nil {
				return err
			}
		}
		var handshake any
		if p.HandshakeAt != "" {
			handshake = p.HandshakeAt
		}
		var rtt, rttAt any
		if p.RTTMillis != nil && *p.RTTMillis >= 0 {
			rtt, rttAt = *p.RTTMillis, t
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_links(src_node,dst_node,path,endpoint,handshake_at,rtt_ms,rtt_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
			ON CONFLICT(src_node,dst_node) DO UPDATE SET
			bytes_per_second=CASE WHEN fabric_links.path<>excluded.path OR fabric_links.endpoint<>excluded.endpoint THEN NULL ELSE fabric_links.bytes_per_second END,
			bandwidth_at=CASE WHEN fabric_links.path<>excluded.path OR fabric_links.endpoint<>excluded.endpoint THEN NULL ELSE fabric_links.bandwidth_at END,
			path=excluded.path,endpoint=excluded.endpoint,handshake_at=COALESCE(excluded.handshake_at,fabric_links.handshake_at),
			rtt_ms=COALESCE(excluded.rtt_ms,fabric_links.rtt_ms),rtt_at=COALESCE(excluded.rtt_at,fabric_links.rtt_at),updated_at=excluded.updated_at`,
			nodeID, p.Node, p.Path, p.Endpoint, handshake, rtt, rttAt, t); err != nil {
			return err
		}
	}
	for _, r := range report.Received {
		if r.Bytes < minBandwidthSample || r.Seconds <= 0 || r.From == nodeID {
			continue
		}
		rate := float64(r.Bytes) / r.Seconds
		if _, err := tx.ExecContext(ctx, `UPDATE fabric_links SET bytes_per_second=CASE WHEN bytes_per_second IS NULL THEN $1 ELSE (bytes_per_second+$1)/2 END,
			bandwidth_at=$2 WHERE src_node=$3 AND dst_node=$4`, rate, t, r.From, nodeID); err != nil {
			return err
		}
	}
	for _, s := range report.Sent {
		if s.Bytes < minBandwidthSample || s.Seconds <= 0 || s.From == nodeID {
			continue
		}
		if _, err := tx.ExecContext(ctx, `UPDATE fabric_links SET bytes_per_second=CASE WHEN bytes_per_second IS NULL THEN $1 ELSE (bytes_per_second+$1)/2 END,
			bandwidth_at=$2 WHERE src_node=$3 AND dst_node=$4`, float64(s.Bytes)/s.Seconds, t, nodeID, s.From); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) FabricLinks(ctx context.Context) ([]FabricLink, error) {
	out := []FabricLink{}
	err := eachRow(ctx, s.db, `SELECT src_node,dst_node,path,endpoint,handshake_at,rtt_ms,rtt_at,bytes_per_second,bandwidth_at,updated_at FROM fabric_links ORDER BY src_node,dst_node`, nil,
		func(rows *sql.Rows) error {
			var l FabricLink
			var handshake, rttAt, bwAt sql.NullString
			var rtt, bw sql.NullFloat64
			if err := rows.Scan(&l.Src, &l.Dst, &l.Path, &l.Endpoint, &handshake, &rtt, &rttAt, &bw, &bwAt, &l.UpdatedAt); err != nil {
				return err
			}
			if handshake.Valid {
				l.HandshakeAt = &handshake.String
			}
			if rtt.Valid {
				l.RTTMillis, l.RTTAt = &rtt.Float64, &rttAt.String
			}
			if bw.Valid {
				l.BytesPerSecond, l.BandwidthAt = &bw.Float64, &bwAt.String
			}
			out = append(out, l)
			return nil
		})
	return out, err
}

const handshakeFresh = 5 * time.Minute

func freshHandshake(at string) bool {
	t, err := time.Parse(time.RFC3339Nano, at)
	return err == nil && time.Since(t) < handshakeFresh
}

func relayPairTx(ctx context.Context, tx *sql.Tx, x, y string) error {
	a, b := x, y
	if b < a {
		a, b = b, a
	}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fabric_relays WHERE node_a=$1 AND node_b=$2)`, a, b).Scan(&exists); err != nil || exists {
		return err
	}
	since := time.Now().Add(-handshakeFresh).UTC().Format(time.RFC3339Nano)
	type candidate struct {
		node     string
		from, to int
	}
	var candidates []candidate
	err := eachRow(ctx, tx, `SELECT f.node_id,f.relay_from,f.relay_to FROM fabric_nodes f JOIN nodes n ON n.id=f.node_id
		WHERE n.enabled AND f.relay_from IS NOT NULL AND f.relay_to IS NOT NULL AND f.node_id NOT IN($1,$2)
		AND EXISTS(SELECT 1 FROM fabric_links l WHERE l.src_node=f.node_id AND l.dst_node=$1 AND l.handshake_at IS NOT NULL AND l.handshake_at::timestamptz>$3::timestamptz)
		AND EXISTS(SELECT 1 FROM fabric_links l WHERE l.src_node=f.node_id AND l.dst_node=$2 AND l.handshake_at IS NOT NULL AND l.handshake_at::timestamptz>$3::timestamptz)
		ORDER BY f.node_id`, []any{a, b, since}, func(rows *sql.Rows) error {
		var c candidate
		if err := rows.Scan(&c.node, &c.from, &c.to); err != nil {
			return err
		}
		candidates = append(candidates, c)
		return nil
	})
	if err != nil {
		return err
	}
	for _, c := range candidates {
		used := map[int]bool{}
		err := eachRow(ctx, tx, `SELECT port_a,port_b FROM fabric_relays WHERE relay_node=$1`, []any{c.node}, func(rows *sql.Rows) error {
			var pa, pb int
			if err := rows.Scan(&pa, &pb); err != nil {
				return err
			}
			used[pa], used[pb] = true, true
			return nil
		})
		if err != nil {
			return err
		}
		var free []int
		for port := c.from; port <= c.to && len(free) < 2; port++ {
			if !used[port] {
				free = append(free, port)
			}
		}
		if len(free) < 2 {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_relays(node_a,node_b,relay_node,port_a,port_b,created_at) VALUES($1,$2,$3,$4,$5,$6)`, a, b, c.node, free[0], free[1], now()); err != nil {
			return err
		}
		return appendCoordinationEventTx(ctx, tx, "fabric_relayed", nil, "node", a, nil, map[string]any{"a": a, "b": b, "relay": c.node, "port_a": free[0], "port_b": free[1]})
	}
	return nil
}

const relayTried = 24 * time.Hour

func unrelayTx(ctx context.Context, tx *sql.Tx, where string, arg any) error {
	var gone [][3]string
	err := eachRow(ctx, tx, `DELETE FROM fabric_relays WHERE `+where+` RETURNING node_a,node_b,relay_node`, []any{arg}, func(rows *sql.Rows) error {
		var g [3]string
		if err := rows.Scan(&g[0], &g[1], &g[2]); err != nil {
			return err
		}
		gone = append(gone, g)
		return nil
	})
	if err != nil {
		return err
	}
	for _, g := range gone {
		if err := appendCoordinationEventTx(ctx, tx, "fabric_unrelayed", nil, "node", g[0], nil, map[string]any{"a": g[0], "b": g[1], "relay": g[2]}); err != nil {
			return err
		}
	}
	return nil
}
