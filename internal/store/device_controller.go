package store

import (
	"context"
	"errors"
)

func (s *Store) RegisterDeviceController(ctx context.Context, node Node, version string) error {
	if node.ID == "" || node.Name == "" || node.OS == "" || node.Architecture == "" {
		return errors.New("node id, name, os, and architecture are required")
	}
	t := now()
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `INSERT INTO nodes(id,name,os,architecture,attributes_json,enabled,created_at,updated_at) VALUES($1,$2,$3,$4,$5,TRUE,$6,$7) ON CONFLICT(id) DO NOTHING`,
		node.ID, node.Name, node.OS, node.Architecture, validJSON(node.Attributes), t, t); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO device_controllers(node_id,version,started_at,last_seen_at) VALUES($1,$2,$3,$4) ON CONFLICT(node_id) DO UPDATE SET version=excluded.version,started_at=excluded.started_at,last_seen_at=excluded.last_seen_at`,
		node.ID, version, t, t); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) SetThermalPolicy(p ThermalPolicy) { s.thermal = p }

func (s *Store) thermalPolicy() ThermalPolicy {
	p := s.thermal
	if p.DiskHotC <= 0 {
		p.DiskHotC = DefaultDiskHotC
	}
	if p.DiskCoolC <= 0 || p.DiskCoolC >= p.DiskHotC {
		p.DiskCoolC = min(DefaultDiskCoolC, p.DiskHotC-5)
	}
	if p.GPUPowerPct <= 0 || p.GPUPowerPct > 100 {
		p.GPUPowerPct = DefaultGPUPowerPct
	}
	return p
}
