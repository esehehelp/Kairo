package hardware

import (
	"database/sql"
	"encoding/json"
)

type Fingerprint struct {
	UtilGPUPct float64 `json:"util_gpu_pct"`
	UtilMemPct float64 `json:"util_mem_pct"`
}

type BenchRun struct {
	ID               string                    `json:"id"`
	HostID           string                    `json:"host_id"`
	DeviceID         string                    `json:"device_id"`
	Class            string                    `json:"class"`
	Kinds            []string                  `json:"kinds"`
	NodeID           string                    `json:"node_id"`
	PeerNodeID       *string                   `json:"peer_node_id,omitempty"`
	Target           string                    `json:"target,omitempty"`
	ExecutionID      string                    `json:"execution_id"`
	State            string                    `json:"state"`
	RequestedBy      string                    `json:"requested_by"`
	CreatedAt        string                    `json:"created_at"`
	StartedAt        *string                   `json:"started_at,omitempty"`
	EndedAt          *string                   `json:"ended_at,omitempty"`
	DriverBuild      *string                   `json:"driver_build,omitempty"`
	Versions         map[string]BenchVersion   `json:"versions,omitempty"`
	DriverVersion    *string                   `json:"driver_version,omitempty"`
	Device           json.RawMessage           `json:"device,omitempty"`
	IdleTemperatureC *float64                  `json:"idle_temperature_c,omitempty"`
	References       map[string]BenchReference `json:"references,omitempty"`
	Valid            *bool                     `json:"valid,omitempty"`
	Reason           *string                   `json:"reason,omitempty"`
	Points           []BenchPoint              `json:"points,omitempty"`
}

type BenchVersion struct {
	Program string `json:"program"`
	Version int    `json:"version"`
	Build   string `json:"build,omitempty"`
}

type BenchReference struct {
	Unit          string       `json:"unit"`
	WorkPerSecond []float64    `json:"work_per_second"`
	Mean          float64      `json:"mean"`
	Spread        float64      `json:"spread"`
	PowerW        *float64     `json:"power_w,omitempty"`
	JoulesPerWork *float64     `json:"joules_per_work,omitempty"`
	Fingerprint   *Fingerprint `json:"fingerprint,omitempty"`
	Valid         bool         `json:"valid"`
	Reason        string       `json:"reason,omitempty"`
}

type BenchPoint struct {
	Seq        int            `json:"seq"`
	Kind       string         `json:"kind"`
	Phase      string         `json:"phase"`
	Settings   DeviceSettings `json:"settings"`
	Metrics    BenchMetrics   `json:"metrics"`
	Valid      bool           `json:"valid"`
	Flags      []string       `json:"flags"`
	MeasuredAt string         `json:"measured_at"`
}

type BenchMetrics struct {
	Unit            string   `json:"unit"`
	Begin           string   `json:"begin"`
	End             string   `json:"end"`
	Seconds         float64  `json:"seconds"`
	Work            float64  `json:"work"`
	WorkPerSecond   float64  `json:"work_per_second"`
	RelPerf         *float64 `json:"rel_perf,omitempty"`
	PowerW          *float64 `json:"power_w,omitempty"`
	Joules          *float64 `json:"joules,omitempty"`
	JoulesPerWork   *float64 `json:"joules_per_work,omitempty"`
	EnergySource    string   `json:"energy_source,omitempty"`
	SMClockMHz      *float64 `json:"sm_clock_mhz,omitempty"`
	MemClockMHz     *float64 `json:"mem_clock_mhz,omitempty"`
	TemperatureC    *float64 `json:"temperature_c,omitempty"`
	TemperatureMaxC *float64 `json:"temperature_max_c,omitempty"`
	EventReasons    *int64   `json:"event_reasons,omitempty"`
	UtilGPUPct      *float64 `json:"util_gpu_pct,omitempty"`
	UtilMemPct      *float64 `json:"util_mem_pct,omitempty"`
	LatencyP50NS    *int64   `json:"latency_p50_ns,omitempty"`
	LatencyP99NS    *int64   `json:"latency_p99_ns,omitempty"`
}

const BenchRunColumns = `id,host_id,device_id,class,kinds_json,node_id,peer_node_id,target,execution_id,state,requested_by,created_at,started_at,ended_at,
	driver_build,versions_json,driver_version,device_json,idle_temperature_c,references_json,valid,reason`

func ScanBenchRun(row interface{ Scan(...any) error }) (BenchRun, error) {
	var r BenchRun
	var kinds string
	var versions, device, references, execution sql.NullString
	var valid sql.NullBool
	if err := row.Scan(&r.ID, &r.HostID, &r.DeviceID, &r.Class, &kinds, &r.NodeID, &r.PeerNodeID, &r.Target, &execution, &r.State, &r.RequestedBy, &r.CreatedAt, &r.StartedAt, &r.EndedAt,
		&r.DriverBuild, &versions, &r.DriverVersion, &device, &r.IdleTemperatureC, &references, &valid, &r.Reason); err != nil {
		return r, err
	}
	r.ExecutionID = execution.String
	if err := json.Unmarshal([]byte(kinds), &r.Kinds); err != nil {
		return r, err
	}
	if versions.Valid {
		if err := json.Unmarshal([]byte(versions.String), &r.Versions); err != nil {
			return r, err
		}
	}
	if device.Valid {
		r.Device = json.RawMessage(device.String)
	}
	if references.Valid {
		if err := json.Unmarshal([]byte(references.String), &r.References); err != nil {
			return r, err
		}
	}
	if valid.Valid {
		r.Valid = &valid.Bool
	}
	return r, nil
}

const (
	BenchWaiting  = "waiting"
	BenchRunning  = "running"
	BenchFinished = "finished"
	BenchPartial  = "partial"
	BenchInvalid  = "invalid"
	BenchFailed   = "failed"
)

func (r BenchRun) Live() bool { return r.State == BenchWaiting || r.State == BenchRunning }

func (r BenchRun) Ended() bool {
	return r.State == BenchFinished || r.State == BenchPartial || r.State == BenchInvalid
}

func (r BenchRun) DoneKinds() []string {
	done := []string{}
	for _, kind := range r.Kinds {
		if _, ok := r.References[kind]; ok {
			done = append(done, kind)
		}
	}
	return done
}
