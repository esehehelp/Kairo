package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

type ServiceLaunch struct {
	VNI        int    `json:"vni"`
	Subnet     string `json:"subnet"`
	MTU        int    `json:"mtu"`
	Address    string `json:"address"`
	Nameserver string `json:"nameserver,omitempty"`
	API        string `json:"api,omitempty"`
	Gateway    string `json:"gateway,omitempty"`
}

const egressFresh = 3 * time.Minute

func (s *Store) SetAttemptsOffLAN(projects []string) {
	s.offLAN = slices.Clone(projects)
}

func (s *Store) egressGatewayTx(ctx context.Context, tx *sql.Tx, vni int, executorID, attemptID string) (string, error) {
	if len(s.offLAN) == 0 {
		return "", nil
	}
	var project string
	err := tx.QueryRowContext(ctx, `SELECT p.external_key FROM attempts a JOIN execution_requests e ON e.id=a.execution_id JOIN coordination_scopes p ON p.id=e.project_scope_id WHERE a.id=$1`, attemptID).Scan(&project)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !slices.Contains(s.offLAN, "*") && !slices.Contains(s.offLAN, project) {
		return "", nil
	}
	var address string
	var ready bool
	var reported sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT a.address,f.egress_ready,f.egress_reported_at FROM executors x JOIN fabric_nodes f ON f.node_id=x.node_id AND f.egress
		JOIN fabric_service_addresses a ON a.vni=$2 AND a.kind='egress' AND a.owner=x.node_id WHERE x.id=$1`, executorID, vni).Scan(&address, &ready, &reported)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !ready || !reported.Valid {
		return "", nil
	}
	if at, err := time.Parse(time.RFC3339Nano, reported.String); err != nil || time.Since(at) > egressFresh {
		return "", nil
	}
	host, _, _ := strings.Cut(address, "/")
	return host, nil
}

const ServiceDomain = "kairo.local"

var serviceLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func serviceNamesTx(ctx context.Context, tx *sql.Tx, vni int) (map[string][]string, error) {
	names := map[string][]string{}
	err := eachRow(ctx, tx, `SELECT DISTINCT lower(`+serviceDNSSQL+`),lower(p.external_key),split_part(sa.address,'/',1) FROM fabric_service_addresses sa
		JOIN attempts a ON a.id=sa.owner AND a.state='running'
		JOIN execution_requests e ON e.id=a.execution_id AND e.state='started'
		JOIN coordination_scopes p ON p.id=e.project_scope_id
		JOIN orchestration_tasks o ON o.task_scope_id=e.task_scope_id
		WHERE sa.kind='attempt' AND sa.vni=$1 AND `+serviceDNSSQL+`<>'' ORDER BY 1,2,3`, []any{vni}, func(rows *sql.Rows) error {
		var label, project, address string
		if err := rows.Scan(&label, &project, &address); err != nil {
			return err
		}
		if serviceLabel.MatchString(label) && serviceLabel.MatchString(project) {
			name := label + "." + project + "." + ServiceDomain
			names[name] = append(names[name], address)
		}
		return nil
	})
	if err != nil || len(names) == 0 {
		return nil, err
	}
	return names, nil
}

func serviceSegmentTx(ctx context.Context, tx *sql.Tx, segmentPrefix, nodeID string) (*FabricSegment, error) {
	seg := &FabricSegment{Purpose: "service"}
	err := tx.QueryRowContext(ctx, `SELECT vni,subnet,mtu FROM fabric_segments WHERE purpose='service' ORDER BY vni LIMIT 1`).Scan(&seg.VNI, &seg.Subnet, &seg.MTU)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if segmentPrefix == "" {
			return nil, nil
		}
		made, err := createSegmentTx(ctx, tx, segmentPrefix, []string{nodeID}, 0, "service")
		if err != nil {
			return nil, err
		}
		seg = &made
	case err != nil:
		return nil, err
	}
	var member bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fabric_segment_members WHERE vni=$1 AND node_id=$2)`, seg.VNI, nodeID).Scan(&member); err != nil || member {
		return seg, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_segment_members(vni,node_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, seg.VNI, nodeID); err != nil {
		return nil, err
	}
	return seg, nil
}

func serviceAddressTx(ctx context.Context, tx *sql.Tx, seg FabricSegment, kind, owner, nodeID string) (string, error) {
	var address string
	err := tx.QueryRowContext(ctx, `SELECT address FROM fabric_service_addresses WHERE vni=$1 AND kind=$2 AND owner=$3`, seg.VNI, kind, owner).Scan(&address)
	if err == nil {
		return address, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fabric_service_addresses a WHERE a.kind='attempt' AND NOT EXISTS(SELECT 1 FROM attempts t WHERE t.id=a.owner AND t.state IN('authorized','running','quiescing'))`); err != nil {
		return "", err
	}
	subnet, err := netip.ParsePrefix(seg.Subnet)
	if err != nil {
		return "", err
	}
	used := map[string]bool{}
	err = eachRow(ctx, tx, `SELECT address FROM fabric_service_addresses WHERE vni=$1`, []any{seg.VNI}, func(rows *sql.Rows) error {
		var a string
		if err := rows.Scan(&a); err != nil {
			return err
		}
		used[a] = true
		return nil
	})
	if err != nil {
		return "", err
	}
	var next int
	if err := tx.QueryRowContext(ctx, `SELECT next_host FROM fabric_segments WHERE vni=$1 FOR UPDATE`, seg.VNI).Scan(&next); err != nil {
		return "", err
	}
	var hosts []netip.Addr
	last := lastHost(subnet)
	for a := subnet.Addr().Next(); a.Less(last) && subnet.Contains(a); a = a.Next() {
		hosts = append(hosts, a)
	}
	for i := range hosts {
		at := (next - 1 + i) % len(hosts)
		prefixed := netip.PrefixFrom(hosts[at], subnet.Bits()).String()
		if used[prefixed] {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_service_addresses(address,vni,kind,owner,node_id,created_at) VALUES($1,$2,$3,$4,$5,$6)`, prefixed, seg.VNI, kind, owner, nodeID, now()); err != nil {
			return "", err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE fabric_segments SET next_host=$1 WHERE vni=$2`, (at+1)%len(hosts)+1, seg.VNI); err != nil {
			return "", err
		}
		return prefixed, nil
	}
	return "", fmt.Errorf("%w: the service segment %s has no address left", ErrFabric, seg.Subnet)
}

func lastHost(p netip.Prefix) netip.Addr {
	a := p.Masked().Addr().As4()
	host := uint32(1)<<(32-p.Bits()) - 1
	v := uint32(a[0])<<24 | uint32(a[1])<<16 | uint32(a[2])<<8 | uint32(a[3])
	v |= host
	v--
	return netip.AddrFrom4([4]byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)})
}

func serviceLaunchTx(ctx context.Context, tx *sql.Tx, attemptID, executorID string) (*ServiceLaunch, error) {
	var nodeID string
	if err := tx.QueryRowContext(ctx, `SELECT node_id FROM executors WHERE id=$1`, executorID).Scan(&nodeID); err != nil {
		return nil, err
	}
	seg := FabricSegment{}
	err := tx.QueryRowContext(ctx, `SELECT s.vni,s.subnet,s.mtu FROM fabric_segments s JOIN fabric_segment_members m ON m.vni=s.vni
		WHERE s.purpose='service' AND m.node_id=$1 ORDER BY s.vni LIMIT 1`, nodeID).Scan(&seg.VNI, &seg.Subnet, &seg.MTU)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	address, err := serviceAddressTx(ctx, tx, seg, "attempt", attemptID, nodeID)
	if err != nil {
		return nil, err
	}
	var host string
	if err := tx.QueryRowContext(ctx, `SELECT address FROM fabric_service_addresses WHERE vni=$1 AND kind='host' AND owner=$2`, seg.VNI, nodeID).Scan(&host); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	nameserver, _, _ := strings.Cut(host, "/")
	return &ServiceLaunch{VNI: seg.VNI, Subnet: seg.Subnet, MTU: seg.MTU, Address: address, Nameserver: nameserver}, nil
}

func attemptServiceAddressTx(ctx context.Context, q queryer, attemptID string) (string, error) {
	var address string
	err := q.QueryRowContext(ctx, `SELECT address FROM fabric_service_addresses WHERE kind='attempt' AND owner=$1`, attemptID).Scan(&address)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return address, err
}

type daemonAPI struct {
	node   string
	port   int
	covers func(address string) bool
}

func (s *Store) SetDaemonAPI(node string, port int, covers func(address string) bool) {
	s.daemonAPI = daemonAPI{node: node, port: port, covers: covers}
}

func (s *Store) daemonAPITx(ctx context.Context, tx *sql.Tx, vni int) (string, error) {
	d := s.daemonAPI
	if d.node == "" || d.port == 0 || d.covers == nil {
		return "", nil
	}
	var address string
	err := tx.QueryRowContext(ctx, `SELECT address FROM fabric_service_addresses WHERE vni=$1 AND kind='host' AND owner=$2`, vni, d.node).Scan(&address)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	host, _, _ := strings.Cut(address, "/")
	if !d.covers(host) {
		return "", nil
	}
	return net.JoinHostPort(host, strconv.Itoa(d.port)), nil
}
