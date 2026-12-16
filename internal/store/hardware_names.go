package store

import (
	"context"
	"database/sql"
	"kairo/internal/machine"
	"kairo/internal/orchestration"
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

func declaredSpec(ctx context.Context, q queryer) (machine.Spec, error) {
	return hardware.DeclaredSpec(ctx, q)
}

func scanBenchRun(row interface{ Scan(...any) error }) (BenchRun, error) {
	return hardware.ScanBenchRun(row)
}

const benchRunColumns = hardware.BenchRunColumns

func applyHostsTx(ctx context.Context, tx *sql.Tx, changes []HostChange, t string) error {
	return hardware.ApplyHostsTx(ctx, tx, changes, t)
}

func hostChangesTx(ctx context.Context, tx *sql.Tx, spec machine.Spec) ([]HostChange, int, error) {
	return hardware.HostChangesTx(ctx, tx, spec)
}

func devicePolicyTx(ctx context.Context, q queryer, hostID, deviceID string) (machine.DevicePolicy, machine.Host, error) {
	return hardware.DevicePolicyTx(ctx, q, hostID, deviceID)
}

func clearReleasedLeaseSettingsTx(ctx context.Context, tx *sql.Tx) error {
	return hardware.ClearReleasedLeaseSettingsTx(ctx, tx)
}

func deleteDeviceSettingTx(ctx context.Context, tx *sql.Tx, setting DeviceSetting, reason string) error {
	return hardware.DeleteDeviceSettingTx(ctx, tx, setting, reason)
}

func deviceSettingsTx(ctx context.Context, q queryer, hostID, deviceID string) ([]DeviceSetting, error) {
	return hardware.DeviceSettingsTx(ctx, q, hostID, deviceID)
}

func hardwareDeviceTx(ctx context.Context, tx *sql.Tx, policy machine.DevicePolicy) (HardwareDevice, error) {
	return hardware.HardwareDeviceTx(ctx, tx, policy)
}

func uncontrollableSettingsTx(ctx context.Context, tx *sql.Tx, policies []machine.DevicePolicy) ([]DeviceSetting, error) {
	return hardware.UncontrollableSettingsTx(ctx, tx, policies)
}

func pruneDeviceStateTx(ctx context.Context, tx *sql.Tx, policies []machine.DevicePolicy, hosts map[string]bool) error {
	return hardware.PruneDeviceStateTx(ctx, tx, policies, hosts)
}

func diskThermalTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, o Observation) error {
	return hardware.DiskThermalTx(ctx, tx, p, o)
}

func hostThermalTx(ctx context.Context, tx *sql.Tx, p ThermalPolicy, nodeID string) error {
	return hardware.HostThermalTx(ctx, tx, p, nodeID)
}

type (
	DeviceOwner         = hardware.DeviceOwner
	DeviceSettings      = hardware.DeviceSettings
	DeviceCapabilities  = hardware.DeviceCapabilities
	DeviceSetting       = hardware.DeviceSetting
	DeviceSettingResult = hardware.DeviceSettingResult
	ControlledDevice    = hardware.ControlledDevice
	DeviceReport        = hardware.DeviceReport
	HardwareHost        = hardware.HardwareHost
	HardwareDevice      = hardware.HardwareDevice
	PolicyExpectation   = hardware.PolicyExpectation
	PolicyDecision      = hardware.PolicyDecision
	PolicyLease         = hardware.PolicyLease
	PolicyUsage         = hardware.PolicyUsage
	PolicyDevice        = hardware.PolicyDevice
	ThermalPolicy       = hardware.ThermalPolicy
	Fingerprint         = hardware.Fingerprint
	BenchRun            = hardware.BenchRun
	BenchVersion        = hardware.BenchVersion
	BenchReference      = hardware.BenchReference
	BenchPoint          = hardware.BenchPoint
	BenchMetrics        = hardware.BenchMetrics
	HostChange          = hardware.HostChange
)

const (
	OwnerThermal            = hardware.OwnerThermal
	OwnerManual             = hardware.OwnerManual
	OwnerBench              = hardware.OwnerBench
	OwnerPolicy             = hardware.OwnerPolicy
	SettingGraphicsClockMax = hardware.SettingGraphicsClockMax
	SettingMemoryClock      = hardware.SettingMemoryClock
	SettingPowerLimit       = hardware.SettingPowerLimit
	SettingMaxFreq          = hardware.SettingMaxFreq
	SettingMaxPerf          = hardware.SettingMaxPerf
	SettingFanSpeed         = hardware.SettingFanSpeed
	HostPolicyRef           = hardware.HostPolicyRef
	BasisProfile            = hardware.BasisProfile
	BasisFallback           = hardware.BasisFallback
	BasisDefault            = hardware.BasisDefault
	BasisThermal            = hardware.BasisThermal
	DefaultDiskHotC         = hardware.DefaultDiskHotC
	DefaultDiskCoolC        = hardware.DefaultDiskCoolC
	DefaultGPUPowerPct      = hardware.DefaultGPUPowerPct
)

var ErrDeviceSettingConflict = hardware.ErrDeviceSettingConflict

const (
	BenchWaiting  = hardware.BenchWaiting
	BenchRunning  = hardware.BenchRunning
	BenchFinished = hardware.BenchFinished
	BenchPartial  = hardware.BenchPartial
	BenchInvalid  = hardware.BenchInvalid
	BenchFailed   = hardware.BenchFailed
)

type (
	BenchKind    = hardware.BenchKind
	NodeBench    = hardware.NodeBench
	BenchRequest = hardware.BenchRequest
	NetBench     = hardware.NetBench
	BenchStatus  = hardware.BenchStatus
	BenchStart   = hardware.BenchStart
	BenchFinish  = hardware.BenchFinish
)

const (
	BenchGPU         = hardware.BenchGPU
	BenchCPU         = hardware.BenchCPU
	BenchStorage     = hardware.BenchStorage
	BenchNetwork     = hardware.BenchNetwork
	BenchDiskPrefix  = hardware.BenchDiskPrefix
	BenchNetPrefix   = hardware.BenchNetPrefix
	SweepClocks      = hardware.SweepClocks
	SweepClocksPower = hardware.SweepClocksPower
	SweepFrequency   = hardware.SweepFrequency
	PhaseReference   = hardware.PhaseReference
	PhaseSweep       = hardware.PhaseSweep
	PhaseMeasure     = hardware.PhaseMeasure
)

var ErrBenchConflict = hardware.ErrBenchConflict

func BenchKinds(class string) []BenchKind {
	return hardware.BenchKinds(class)
}

func FindBenchKind(name string) (BenchKind, bool) {
	return hardware.FindBenchKind(name)
}

func linkBenchExecutionsTx(ctx context.Context, tx *sql.Tx, runID, executionID string) error {
	return hardware.LinkBenchExecutionsTx(ctx, tx, runID, executionID)
}

func benchTaskExecutionTx(ctx context.Context, tx *sql.Tx, taskScopeID, executionID, reason string) error {
	return hardware.BenchTaskExecutionTx(ctx, tx, taskScopeID, executionID, reason)
}

func planBenchRunTx(ctx context.Context, tx *sql.Tx, req BenchRequest) (BenchRun, orchestration.Execution, error) {
	return hardware.PlanBenchRunTx(ctx, tx, req)
}

func nodeBenchTx(ctx context.Context, q queryer, nodeID string) (NodeBench, error) {
	return hardware.NodeBenchTx(ctx, q, nodeID)
}

func launchBenchDiskTx(ctx context.Context, q queryer, executionID string) (string, error) {
	return hardware.LaunchBenchDiskTx(ctx, q, executionID)
}

func RelSpread(values []float64) float64 {
	return hardware.RelSpread(values)
}
