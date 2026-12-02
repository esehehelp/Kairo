package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
)

type ServiceLaunch struct {
	VNI     int    `json:"vni"`
	Subnet  string `json:"subnet"`
	MTU     int    `json:"mtu"`
	Address string `json:"address"`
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
	return &ServiceLaunch{VNI: seg.VNI, Subnet: seg.Subnet, MTU: seg.MTU, Address: address}, nil
}

func attemptServiceAddressTx(ctx context.Context, q queryer, attemptID string) (string, error) {
	var address string
	err := q.QueryRowContext(ctx, `SELECT address FROM fabric_service_addresses WHERE kind='attempt' AND owner=$1`, attemptID).Scan(&address)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return address, err
}
