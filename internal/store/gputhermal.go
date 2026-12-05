package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const (
	gpuReasonHWSlowdown = 0x8
	gpuReasonSWThermal  = 0x20
	gpuReasonHWThermal  = 0x40
	gpuThermalReasons   = gpuReasonHWSlowdown | gpuReasonSWThermal | gpuReasonHWThermal
	GPUThrottledAfter   = 5 * time.Minute
)

func gpuThermalReasonNames(reasons int64) []string {
	var out []string
	for _, r := range []struct {
		bit  int64
		name string
	}{{gpuReasonSWThermal, "sw-thermal"}, {gpuReasonHWThermal, "hw-thermal"}, {gpuReasonHWSlowdown, "hw-slowdown"}} {
		if reasons&r.bit != 0 {
			out = append(out, r.name)
		}
	}
	return out
}

func gpuThrottleTx(ctx context.Context, tx *sql.Tx, o Observation) error {
	if o.Device == nil || o.Device.EventReasons == nil {
		return nil
	}
	var kind, nodeID, identity string
	var throttleSince, hotSince sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT kind,node_id,stable_identity,throttle_since,hot_since FROM resource_instances WHERE id=$1`, o.ResourceID).
		Scan(&kind, &nodeID, &identity, &throttleSince, &hotSince)
	if errors.Is(err, sql.ErrNoRows) || err == nil && kind != "gpu" {
		return nil
	}
	if err != nil {
		return err
	}
	reasons := *o.Device.EventReasons & gpuThermalReasons
	payload := map[string]any{"node_id": nodeID, "gpu": identity, "reasons": gpuThermalReasonNames(reasons)}
	if o.TemperatureC != nil {
		payload["temperature_c"] = *o.TemperatureC
	}
	if o.Device.SMClockMHz != nil {
		payload["sm_clock_mhz"] = *o.Device.SMClockMHz
	}
	if reasons == 0 {
		if !throttleSince.Valid {
			return nil
		}
		if _, err = tx.ExecContext(ctx, `UPDATE resource_instances SET throttle_since=NULL,hot_since=NULL WHERE id=$1`, o.ResourceID); err != nil {
			return err
		}
		if !hotSince.Valid {
			return nil
		}
		payload["hot_since"] = hotSince.String
		return appendCoordinationEventTx(ctx, tx, "gpu_throttle_ended", nil, "resource", o.ResourceID, nil, payload)
	}
	if !throttleSince.Valid {
		_, err = tx.ExecContext(ctx, `UPDATE resource_instances SET throttle_since=$1 WHERE id=$2`, o.ObservedAt, o.ResourceID)
		return err
	}
	if hotSince.Valid {
		return nil
	}
	since, err1 := time.Parse(time.RFC3339Nano, throttleSince.String)
	at, err2 := time.Parse(time.RFC3339Nano, o.ObservedAt)
	if err1 != nil || err2 != nil || at.Sub(since) < GPUThrottledAfter {
		return nil
	}
	if _, err = tx.ExecContext(ctx, `UPDATE resource_instances SET hot_since=$1 WHERE id=$2`, throttleSince.String, o.ResourceID); err != nil {
		return err
	}
	payload["throttled_since"] = throttleSince.String
	return appendCoordinationEventTx(ctx, tx, "gpu_throttled", nil, "resource", o.ResourceID, nil, payload)
}
