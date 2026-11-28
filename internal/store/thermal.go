package store

import (
	"context"
	"database/sql"
	"errors"
)

// Disk temperatures (README: Disk temperatures): the filesystem provider
// reports with each disk resource's observation the temperature of the disk
// it is on (its hottest one). A disk's own warning threshold can be set too
// high to warn of anything (an NVMe drive by a GPU dropped off its bus with
// its warning at 100 C), so Kairo judges by its own: a disk whose temperature
// reaches DiskHotC is hot (resource_instances.hot_since, event disk_hot)
// until it falls under DiskCoolC (event disk_cooled).

// ThermalPolicy is what temperature makes a disk hot, and cool again.
type ThermalPolicy struct {
	DiskHotC  float64
	DiskCoolC float64
}

// Defaults of the thermal policy.
const (
	DefaultDiskHotC  = 70
	DefaultDiskCoolC = 60
)

// SetThermalPolicy replaces the thermal settings (a zero field keeps its
// default).
func (s *Store) SetThermalPolicy(p ThermalPolicy) { s.thermal = p }

// thermalPolicy is the thermal policy, a zero field taken as its default.
func (s *Store) thermalPolicy() ThermalPolicy {
	p := s.thermal
	if p.DiskHotC <= 0 {
		p.DiskHotC = DefaultDiskHotC
	}
	if p.DiskCoolC <= 0 || p.DiskCoolC >= p.DiskHotC {
		p.DiskCoolC = min(DefaultDiskCoolC, p.DiskHotC-5)
	}
	return p
}

// diskThermalTx marks the disk observation o is of hot when its temperature
// reaches the policy's, and not hot once it falls under the cool one, with
// an event each time.
func diskThermalTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, o Observation) error {
	if o.TemperatureC == nil {
		return nil
	}
	var kind, nodeID, identity string
	var hotSince sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT kind,node_id,stable_identity,hot_since FROM resource_instances WHERE id=$1`, o.ResourceID).Scan(&kind, &nodeID, &identity, &hotSince)
	if errors.Is(err, sql.ErrNoRows) || err == nil && kind != "disk" {
		return nil
	}
	if err != nil {
		return err
	}
	t := *o.TemperatureC
	var event string
	switch {
	case !hotSince.Valid && t >= p.DiskHotC:
		event = "disk_hot"
		_, err = tx.ExecContext(ctx, `UPDATE resource_instances SET hot_since=$1 WHERE id=$2`, o.ObservedAt, o.ResourceID)
	case hotSince.Valid && t < p.DiskCoolC:
		event = "disk_cooled"
		_, err = tx.ExecContext(ctx, `UPDATE resource_instances SET hot_since=NULL WHERE id=$1`, o.ResourceID)
	default:
		return nil
	}
	if err != nil {
		return err
	}
	payload := map[string]any{"node_id": nodeID, "filesystem": identity, "temperature_c": t, "hot_c": p.DiskHotC, "cool_c": p.DiskCoolC}
	if hotSince.Valid {
		payload["hot_since"] = hotSince.String
	}
	return appendCoordinationEventTx(ctx, tx, event, nil, "resource", o.ResourceID, nil, payload)
}
