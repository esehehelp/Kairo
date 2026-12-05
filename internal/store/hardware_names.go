package store

import (
	"context"
	"database/sql"
	"time"

	"kairo/internal/store/hardware"
)

type hardwareStore = hardware.Store

type (
	Observation      = hardware.Observation
	DeviceSample     = hardware.DeviceSample
	DeviceProperties = hardware.DeviceProperties
	DeviceReading    = hardware.DeviceReading
	AttemptEnergy    = hardware.AttemptEnergy
	ControllerSample = hardware.ControllerSample
	CPUEnergy        = hardware.CPUEnergy
	HardwareSeries   = hardware.HardwareSeries
	HardwareSamples  = hardware.HardwareSamples
	LeaseInterval    = hardware.LeaseInterval
)

const (
	HistoryInterval = hardware.HistoryInterval
	AlertDiskHealth = hardware.AlertDiskHealth
)

var HistoryRetention = 72 * time.Hour

func HostCPUDevice(hostID string) string { return hardware.HostCPUDevice(hostID) }

func sampleStamp(t time.Time) string { return hardware.SampleStamp(t) }

func recordDeviceSampleTx(ctx context.Context, tx *sql.Tx, resourceID, observedAt, validUntil string, sample DeviceSample) error {
	return hardware.RecordDeviceSampleTx(ctx, tx, resourceID, observedAt, validUntil, sample)
}

func recordHistoryTx(ctx context.Context, tx *sql.Tx, o Observation) error {
	return hardware.RecordHistoryTx(ctx, tx, o)
}

func diskHealthTx(ctx context.Context, tx *sql.Tx, o Observation) error {
	return hardware.DiskHealthTx(ctx, tx, o)
}

func (s *Store) deviceReadings(ctx context.Context) (map[string]DeviceReading, error) {
	return s.hardwareStore.DeviceReadings(ctx)
}

func (s *Store) taskAttemptEnergy(ctx context.Context, taskScopeID string) (map[string]AttemptEnergy, error) {
	return s.hardwareStore.TaskAttemptEnergy(ctx, taskScopeID)
}
