package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"slices"

	"kairo/internal/machine"
)

type ThermalPolicy struct {
	DiskHotC    float64
	DiskCoolC   float64
	GPUPowerPct float64
}

const (
	DefaultDiskHotC    = 70
	DefaultDiskCoolC   = 60
	DefaultGPUPowerPct = 70
)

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
	case hotSince.Valid:
		return hostThermalTx(ctx, tx, p, nodeID)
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
	if err = appendCoordinationEventTx(ctx, tx, event, nil, "resource", o.ResourceID, nil, payload); err != nil {
		return err
	}
	return hostThermalTx(ctx, tx, p, nodeID)
}

const thermalRef = "disk"

func hostThermalTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, nodeID string) error {
	spec, err := declaredSpec(ctx, tx)
	if err != nil {
		return err
	}
	var host *machine.Host
	for i := range spec.Hosts {
		if slices.Contains(spec.Hosts[i].Nodes, nodeID) {
			host = &spec.Hosts[i]
		}
	}
	if host == nil {
		return nil
	}
	var hot bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM resource_instances WHERE kind='disk' AND node_id=ANY($1::text[]) AND hot_since IS NOT NULL)`, host.Nodes).Scan(&hot); err != nil {
		return err
	}
	for _, device := range spec.DevicePolicies() {
		if device.HostID != host.ID || device.Kind != "gpu" || !device.Controllable() {
			continue
		}
		settings, err := deviceSettingsTx(ctx, tx, host.ID, device.DeviceID)
		if err != nil {
			return err
		}
		var current *DeviceSetting
		var base DeviceSettings
		for i, s := range settings {
			if s.Owner.Kind == OwnerThermal {
				current = &settings[i]
			} else if base.IsDefault() && !s.Settings.IsDefault() {
				base = s.Settings
			}
		}
		if !hot {
			if current != nil {
				if err := deleteDeviceSettingTx(ctx, tx, *current, "no disk of host "+host.ID+" is hot"); err != nil {
					return err
				}
			}
			continue
		}
		var capsJSON sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT capabilities_json FROM device_state WHERE host_id=$1 AND device_id=$2`, host.ID, device.DeviceID).Scan(&capsJSON); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var caps DeviceCapabilities
		if !capsJSON.Valid || json.Unmarshal([]byte(capsJSON.String), &caps) != nil || !slices.Contains(caps.Settings, SettingPowerLimit) {
			continue
		}
		reference := caps.PowerLimitDefaultW
		if reference == nil {
			reference = caps.PowerLimitMaxW
		}
		if reference == nil {
			continue
		}
		limit := int(math.Round(*reference * p.GPUPowerPct / 100))
		if caps.PowerLimitMinW != nil && float64(limit) < *caps.PowerLimitMinW {
			limit = int(math.Ceil(*caps.PowerLimitMinW))
		}
		if base.PowerLimitW != nil && *base.PowerLimitW < limit {
			limit = *base.PowerLimitW
		}
		want := base
		want.PowerLimitW = &limit
		if caps.Check(want) != nil {
			want = DeviceSettings{PowerLimitW: &limit}
			if caps.Check(want) != nil {
				continue
			}
		}
		if current != nil && current.Settings.Equal(want) {
			continue
		}
		body, err := json.Marshal(want)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO device_settings(host_id,device_id,owner_kind,owner_ref,lease_id,settings_json,requested_by,requested_at) VALUES($1,$2,$3,$4,NULL,$5,'kairo',$6)
			ON CONFLICT(host_id,device_id,owner_kind) DO UPDATE SET settings_json=excluded.settings_json,requested_at=excluded.requested_at`,
			host.ID, device.DeviceID, OwnerThermal, thermalRef, string(body), now()); err != nil {
			return err
		}
		result, err := settingChangedTx(ctx, tx, host.ID, device.DeviceID, settings)
		if err != nil {
			return err
		}
		if err = appendCoordinationEventTx(ctx, tx, "device_setting_requested", nil, "device", host.ID+"/"+device.DeviceID, nil, map[string]any{
			"host_id": host.ID, "device_id": device.DeviceID, "owner": DeviceOwner{Kind: OwnerThermal, Ref: thermalRef}, "settings": want, "actor": "kairo",
			"reason": "a disk of the host is hot", "generation": result.Generation}); err != nil {
			return err
		}
	}
	return nil
}
