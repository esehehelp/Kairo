package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
)

type FabricPlan struct {
	Prefix        string
	ASN           uint32
	VXLANPort     int
	SegmentPrefix string
	ServicePolicy string
	Stun          []string
	Networks      []FabricNetwork
	DaemonNode    string
	Reflectors    []string
}

const (
	DefaultFabricASN       = 4200000000
	DefaultFabricVXLANPort = 4789
)

func (p FabricPlan) withDefaults() FabricPlan {
	if p.ASN == 0 {
		p.ASN = DefaultFabricASN
	}
	if p.VXLANPort == 0 {
		p.VXLANPort = DefaultFabricVXLANPort
	}
	return p
}

type FabricRouting struct {
	ASN        uint32   `json:"asn"`
	VXLANPort  int      `json:"vxlan_port"`
	Reflectors []string `json:"reflectors"`
	Reflector  bool     `json:"reflector,omitempty"`
	missing    []string
}

type FabricSegment struct {
	VNI         int                 `json:"vni"`
	Subnet      string              `json:"subnet"`
	MTU         int                 `json:"mtu"`
	Purpose     string              `json:"purpose,omitempty"`
	Nodes       []string            `json:"nodes,omitempty"`
	Created     string              `json:"created_at,omitempty"`
	HostAddress string              `json:"host_address,omitempty"`
	Names       map[string][]string `json:"names,omitempty"`
	Policy      *ServicePolicy      `json:"policy,omitempty"`
	Name        string              `json:"name,omitempty"`
	HostsOnly   bool                `json:"hosts_only,omitempty"`
}

const (
	fabricReflectors   = 2
	reflectorLiveness  = 10 * time.Minute
	firstSegmentVNI    = 10000
	firstGangVNI       = 100000
	segmentSubnetBits  = 24
	DefaultSegmentMTU  = 1370
	minimumSegmentMTU  = 1280
	maximumSegmentMTUs = 9000
)

func routingTx(ctx context.Context, tx *sql.Tx, nodeID string, plan FabricPlan) (*FabricRouting, error) {
	var routing bool
	if err := tx.QueryRowContext(ctx, `SELECT routing FROM fabric_nodes WHERE node_id=$1`, nodeID).Scan(&routing); err != nil || !routing {
		return nil, err
	}
	r := &FabricRouting{ASN: plan.ASN, VXLANPort: plan.VXLANPort, Reflectors: []string{}}
	if len(plan.Reflectors) > 0 {
		addresses := map[string]string{}
		err := eachRow(ctx, tx, `SELECT f.node_id,f.address FROM fabric_nodes f JOIN nodes n ON n.id=f.node_id WHERE n.enabled AND f.routing AND f.node_id=ANY($1::text[])`, []any{plan.Reflectors}, func(rows *sql.Rows) error {
			var id, address string
			if err := rows.Scan(&id, &address); err != nil {
				return err
			}
			addresses[id] = address
			return nil
		})
		if err != nil {
			return nil, err
		}
		for _, id := range plan.Reflectors {
			if a := addresses[id]; a != "" {
				r.Reflectors = append(r.Reflectors, a)
			} else {
				r.missing = append(r.missing, id)
			}
		}
		if len(r.Reflectors) > 0 {
			r.Reflector = addresses[nodeID] != ""
			return r, nil
		}
	}
	since := time.Now().Add(-reflectorLiveness).UTC().Format(time.RFC3339Nano)
	var ids []string
	err := eachRow(ctx, tx, `SELECT f.node_id,f.address FROM fabric_nodes f JOIN nodes n ON n.id=f.node_id
		WHERE n.enabled AND f.routing AND EXISTS(SELECT 1 FROM fabric_links l WHERE l.src_node=f.node_id AND l.updated_at::timestamptz>$1::timestamptz)
		ORDER BY (f.endpoints_json<>'[]') DESC, f.node_id LIMIT $2`, []any{since, fabricReflectors}, func(rows *sql.Rows) error {
		var id, address string
		if err := rows.Scan(&id, &address); err != nil {
			return err
		}
		ids = append(ids, id)
		r.Reflectors = append(r.Reflectors, address)
		return nil
	})
	if err != nil {
		return nil, err
	}
	r.Reflector = slices.Contains(ids, nodeID)
	return r, nil
}

func segmentsOfTx(ctx context.Context, tx *sql.Tx, nodeID string) ([]FabricSegment, error) {
	var out []FabricSegment
	err := eachRow(ctx, tx, `SELECT s.vni,s.subnet,s.mtu,s.purpose,s.name,s.hosts_only,COALESCE((SELECT a.address FROM fabric_service_addresses a WHERE a.vni=s.vni AND a.kind='host' AND a.owner=$1),'')
		FROM fabric_segments s JOIN fabric_segment_members m ON m.vni=s.vni
		WHERE m.node_id=$1 ORDER BY s.vni`, []any{nodeID}, func(rows *sql.Rows) error {
		var seg FabricSegment
		if err := rows.Scan(&seg.VNI, &seg.Subnet, &seg.MTU, &seg.Purpose, &seg.Name, &seg.HostsOnly, &seg.HostAddress); err != nil {
			return err
		}
		out = append(out, seg)
		return nil
	})
	return out, err
}

func (s *Store) CreateFabricSegment(ctx context.Context, segmentPrefix string, nodes []string, mtu int) (FabricSegment, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return FabricSegment{}, err
	}
	defer tx.Rollback()
	seg, err := createSegmentTx(ctx, tx, segmentPrefix, nodes, mtu, "manual")
	if err != nil {
		return FabricSegment{}, err
	}
	return seg, tx.Commit()
}

func createSegmentTx(ctx context.Context, tx *sql.Tx, segmentPrefix string, nodes []string, mtu int, purpose string) (FabricSegment, error) {
	p, err := netip.ParsePrefix(segmentPrefix)
	if err != nil || !p.Addr().Is4() || p.Masked() != p || p.Bits() > segmentSubnetBits {
		return FabricSegment{}, fmt.Errorf("%w: segment prefix %q: an IPv4 network of /%d or more (the daemon's [fabric] segment_prefix)", ErrFabric, segmentPrefix, segmentSubnetBits)
	}
	if mtu == 0 {
		mtu = DefaultSegmentMTU
	}
	if mtu < minimumSegmentMTU || mtu > maximumSegmentMTUs {
		return FabricSegment{}, fmt.Errorf("%w: segment MTU %d (from %d to %d)", ErrFabric, mtu, minimumSegmentMTU, maximumSegmentMTUs)
	}
	nodes = slices.Clone(nodes)
	slices.Sort(nodes)
	nodes = slices.Compact(nodes)
	if len(nodes) == 0 {
		return FabricSegment{}, fmt.Errorf("%w: a segment needs nodes", ErrFabric)
	}
	for _, n := range nodes {
		var routing bool
		err := tx.QueryRowContext(ctx, `SELECT routing FROM fabric_nodes WHERE node_id=$1`, n).Scan(&routing)
		if errors.Is(err, sql.ErrNoRows) {
			return FabricSegment{}, fmt.Errorf("%w: node %s is not on the fabric", ErrFabric, n)
		}
		if err != nil {
			return FabricSegment{}, err
		}
		if !routing {
			return FabricSegment{}, fmt.Errorf("%w: node %s runs no FRR (only an agent's node carries segments)", ErrFabric, n)
		}
	}
	usedVNI := map[int]bool{}
	usedSubnet := map[string]bool{}
	err = eachRow(ctx, tx, `SELECT vni,subnet FROM fabric_segments`, nil, func(rows *sql.Rows) error {
		var vni int
		var subnet string
		if err := rows.Scan(&vni, &subnet); err != nil {
			return err
		}
		usedVNI[vni], usedSubnet[subnet] = true, true
		return nil
	})
	if err != nil {
		return FabricSegment{}, err
	}
	base := p.Addr().As4()
	count := 1 << (segmentSubnetBits - p.Bits())
	free := func(start int) string {
		for j := 0; j < count; j++ {
			i := (start + j) % count
			a := base
			a[1] += byte(i >> 8)
			a[2] += byte(i)
			subnet := netip.PrefixFrom(netip.AddrFrom4(a), segmentSubnetBits).Masked().String()
			if !usedSubnet[subnet] && p.Contains(netip.AddrFrom4(a)) {
				return subnet
			}
		}
		return ""
	}
	seg := FabricSegment{VNI: firstSegmentVNI, MTU: mtu, Purpose: purpose, Nodes: nodes, Created: now()}
	if purpose == "gang" && free(0) != "" {
		if err := tx.QueryRowContext(ctx, `SELECT nextval('fabric_gang_vni')`).Scan(&seg.VNI); err != nil {
			return FabricSegment{}, err
		}
	}
	for usedVNI[seg.VNI] {
		seg.VNI++
	}
	start := 0
	if purpose == "gang" {
		start = (seg.VNI - firstGangVNI) % count
	}
	seg.Subnet = free(start)
	if seg.Subnet == "" {
		return FabricSegment{}, fmt.Errorf("%w: every /%d of %s is a segment's", ErrFabric, segmentSubnetBits, segmentPrefix)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_segments(vni,subnet,mtu,purpose,created_at) VALUES($1,$2,$3,$4,$5)`, seg.VNI, seg.Subnet, seg.MTU, seg.Purpose, seg.Created); err != nil {
		return FabricSegment{}, err
	}
	for _, n := range nodes {
		if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_segment_members(vni,node_id) VALUES($1,$2)`, seg.VNI, n); err != nil {
			return FabricSegment{}, err
		}
	}
	if err := appendCoordinationEventTx(ctx, tx, "fabric_segment_created", nil, "fabric_segment", strconv.Itoa(seg.VNI), nil, map[string]any{"vni": seg.VNI, "subnet": seg.Subnet, "mtu": seg.MTU, "nodes": nodes, "purpose": purpose}); err != nil {
		return FabricSegment{}, err
	}
	return seg, nil
}

func (s *Store) DeleteFabricSegment(ctx context.Context, vni int) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var purpose string
	err = tx.QueryRowContext(ctx, `SELECT purpose FROM fabric_segments WHERE vni=$1`, vni).Scan(&purpose)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: segment %d", ErrNotFound, vni)
	}
	if err != nil {
		return err
	}
	switch purpose {
	case "manual":
	case "network":
		return fmt.Errorf("%w: segment %d is a network declared in the daemon's [[fabric.networks]]: it goes when its declaration does", ErrFabric, vni)
	default:
		return fmt.Errorf("%w: segment %d is a %s segment: it goes with what made it", ErrFabric, vni, purpose)
	}
	if err := deleteSegmentTx(ctx, tx, vni); err != nil {
		return err
	}
	return tx.Commit()
}

func deleteSegmentTx(ctx context.Context, tx *sql.Tx, vni int) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM fabric_segments WHERE vni=$1`, vni); err != nil {
		return err
	}
	return appendCoordinationEventTx(ctx, tx, "fabric_segment_deleted", nil, "fabric_segment", strconv.Itoa(vni), nil, map[string]any{"vni": vni})
}

func (s *Store) FabricSegments(ctx context.Context) ([]FabricSegment, error) {
	out := []FabricSegment{}
	err := eachRow(ctx, s.db, `SELECT s.vni,s.subnet,s.mtu,s.purpose,s.name,s.hosts_only,s.created_at,COALESCE(string_agg(m.node_id,',' ORDER BY m.node_id),'')
		FROM fabric_segments s LEFT JOIN fabric_segment_members m ON m.vni=s.vni GROUP BY s.vni ORDER BY s.vni`, nil, func(rows *sql.Rows) error {
		var seg FabricSegment
		var nodes string
		if err := rows.Scan(&seg.VNI, &seg.Subnet, &seg.MTU, &seg.Purpose, &seg.Name, &seg.HostsOnly, &seg.Created, &nodes); err != nil {
			return err
		}
		if nodes != "" {
			seg.Nodes = strings.Split(nodes, ",")
		}
		out = append(out, seg)
		return nil
	})
	return out, err
}
