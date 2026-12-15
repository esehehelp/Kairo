package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
	"strings"
)

type FabricNetwork struct {
	Name      string `json:"name"`
	VNI       int    `json:"vni"`
	Prefix    string `json:"prefix"`
	MTU       int    `json:"mtu,omitempty"`
	HostsOnly bool   `json:"hosts_only,omitempty"`
}

const ManagementNetwork = "management"

func declaredNetworkTx(ctx context.Context, tx *sql.Tx, n FabricNetwork, nodeID string) error {
	mtu := n.MTU
	if mtu == 0 {
		mtu = DefaultSegmentMTU
	}
	prefix, err := netip.ParsePrefix(n.Prefix)
	if err != nil {
		return fmt.Errorf("%w: network %s: prefix %q", ErrFabric, n.Name, n.Prefix)
	}
	subnet := prefix.Masked().String()
	var purpose, name, have string
	var haveMTU int
	var hostsOnly bool
	err = tx.QueryRowContext(ctx, `SELECT purpose,name,subnet,mtu,hosts_only FROM fabric_segments WHERE vni=$1`, n.VNI).Scan(&purpose, &name, &have, &haveMTU, &hostsOnly)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		var other int
		err := tx.QueryRowContext(ctx, `SELECT vni FROM fabric_segments WHERE subnet=$1 OR (purpose='network' AND name=$2)`, subnet, n.Name).Scan(&other)
		if err == nil {
			var keptVNI int
			var keptSubnet string
			if err := tx.QueryRowContext(ctx, `SELECT vni,subnet FROM fabric_segments WHERE purpose='network' AND name=$1`, n.Name).Scan(&keptVNI, &keptSubnet); err == nil {
				if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_segment_members(vni,node_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, keptVNI, nodeID); err != nil {
					return err
				}
				if _, err := serviceAddressTx(ctx, tx, FabricSegment{VNI: keptVNI, Subnet: keptSubnet}, "host", nodeID, nodeID); err != nil {
					return err
				}
			} else if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			return fmt.Errorf("%w: network %s (VNI %d, %s): VNI %d already has its name or its subnet, and the network stays as first made", ErrFabric, n.Name, n.VNI, subnet, other)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_segments(vni,subnet,mtu,purpose,name,hosts_only,created_at) VALUES($1,$2,$3,'network',$4,$5,$6)`, n.VNI, subnet, mtu, n.Name, n.HostsOnly, now()); err != nil {
			return err
		}
		if err := appendCoordinationEventTx(ctx, tx, "fabric_network_made", nil, "fabric_segment", fmt.Sprint(n.VNI), nil, map[string]any{"name": n.Name, "vni": n.VNI, "subnet": subnet, "hosts_only": n.HostsOnly}); err != nil {
			return err
		}
	case err != nil:
		return err
	case purpose != "network":
		return fmt.Errorf("%w: network %s (VNI %d, %s): VNI %d is already a %s segment on %s", ErrFabric, n.Name, n.VNI, subnet, n.VNI, purpose, have)
	case name != n.Name || have != subnet:
		if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_segment_members(vni,node_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, n.VNI, nodeID); err != nil {
			return err
		}
		if _, err := serviceAddressTx(ctx, tx, FabricSegment{VNI: n.VNI, Subnet: have}, "host", nodeID, nodeID); err != nil {
			return err
		}
		return fmt.Errorf("%w: network %s (VNI %d, %s): VNI %d is already network %s on %s, which it stays; a declared network's VNI and prefix stay as first made", ErrFabric, n.Name, n.VNI, subnet, n.VNI, name, have)
	case haveMTU != mtu || hostsOnly != n.HostsOnly:
		if _, err := tx.ExecContext(ctx, `UPDATE fabric_segments SET mtu=$1,hosts_only=$2 WHERE vni=$3`, mtu, n.HostsOnly, n.VNI); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fabric_segment_members(vni,node_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, n.VNI, nodeID); err != nil {
		return err
	}
	_, err = serviceAddressTx(ctx, tx, FabricSegment{VNI: n.VNI, Subnet: subnet}, "host", nodeID, nodeID)
	return err
}

func dropUndeclaredNetworksTx(ctx context.Context, tx *sql.Tx, networks []FabricNetwork) error {
	names := make([]string, 0, len(networks))
	vnis := make([]int, 0, len(networks))
	for _, n := range networks {
		names = append(names, n.Name)
		vnis = append(vnis, n.VNI)
	}
	var gone []int
	err := eachRow(ctx, tx, `SELECT vni FROM fabric_segments WHERE purpose='network' AND NOT (name = ANY($1::text[])) AND NOT (vni = ANY($2::int[]))`, []any{names, vnis}, func(rows *sql.Rows) error {
		var vni int
		if err := rows.Scan(&vni); err != nil {
			return err
		}
		gone = append(gone, vni)
		return nil
	})
	if err != nil {
		return err
	}
	for _, vni := range gone {
		if err := deleteSegmentTx(ctx, tx, vni); err != nil {
			return err
		}
	}
	return nil
}

func networkAddressTx(ctx context.Context, tx *sql.Tx, network, nodeID string) (string, error) {
	if nodeID == "" {
		return "", nil
	}
	var address string
	err := tx.QueryRowContext(ctx, `SELECT a.address FROM fabric_service_addresses a JOIN fabric_segments s ON s.vni=a.vni
		JOIN fabric_segment_members m ON m.vni=s.vni AND m.node_id=a.owner JOIN fabric_nodes f ON f.node_id=a.owner AND f.routing
		WHERE s.purpose='network' AND s.name=$1 AND a.kind='host' AND a.owner=$2`, network, nodeID).Scan(&address)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	host, _, _ := strings.Cut(address, "/")
	return host, nil
}
