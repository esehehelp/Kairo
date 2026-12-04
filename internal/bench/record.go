package bench

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"runtime"
	"sync"
	"time"

	"kairo/internal/buildinfo"
)

const Schema = "kairo.bench/v1"

const program = "kairo"

type header struct {
	Schema   string `json:"schema"`
	Type     string `json:"type"`
	RunID    string `json:"run_id"`
	Program  string `json:"program"`
	Workload string `json:"workload"`
	Wall     string `json:"wall"`
	MonoNS   int64  `json:"mono_ns"`
}

type startRecord struct {
	header
	Version int            `json:"version"`
	Build   string         `json:"build"`
	Params  map[string]any `json:"params"`
	Units   []string       `json:"units"`
	Host    hostInfo       `json:"host"`
	Device  map[string]any `json:"device"`
	Setup   map[string]any `json:"setup"`
}

type intervalRecord struct {
	header
	Index        int               `json:"index"`
	BeginNS      int64             `json:"begin_ns"`
	EndNS        int64             `json:"end_ns"`
	Work         map[string]uint64 `json:"work"`
	Ops          uint64            `json:"ops"`
	DeviceBusyNS *int64            `json:"device_busy_ns"`
	Latency      *latencySummary   `json:"latency"`
}

type endRecord struct {
	header
	Reason       string            `json:"reason"`
	Limit        string            `json:"limit,omitempty"`
	LimitDetail  string            `json:"limit_detail,omitempty"`
	Error        *string           `json:"error"`
	ElapsedNS    int64             `json:"elapsed_ns"`
	Intervals    int               `json:"intervals"`
	Work         map[string]uint64 `json:"work"`
	Ops          uint64            `json:"ops"`
	DeviceBusyNS *int64            `json:"device_busy_ns"`
	Latency      *latencySummary   `json:"latency"`
	BytesWritten *int64            `json:"bytes_written,omitempty"`
	FileRemoved  *bool             `json:"file_removed,omitempty"`
	Params       map[string]any    `json:"params,omitempty"`
	Device       map[string]any    `json:"device,omitempty"`
}

type hostInfo struct {
	Hostname    string  `json:"hostname"`
	OS          string  `json:"os"`
	OSVersion   string  `json:"os_version"`
	Arch        string  `json:"arch"`
	CPUModel    *string `json:"cpu_model"`
	LogicalCPUs int     `json:"logical_cpus"`
}

func currentHost() hostInfo {
	name, _ := os.Hostname()
	h := hostInfo{Hostname: name, OS: runtime.GOOS, OSVersion: osVersion(), Arch: runtime.GOARCH, LogicalCPUs: runtime.NumCPU()}
	if model := cpuModel(); model != "" {
		h.CPUModel = &model
	}
	return h
}

type emitter struct {
	mu       sync.Mutex
	enc      *json.Encoder
	runID    string
	workload string
	started  bool
	origin   int64
}

func newEmitter(w io.Writer, workload string) *emitter {
	return &emitter{enc: json.NewEncoder(w), runID: newRunID(), workload: workload}
}

func newRunID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

const wallFormat = "2006-01-02T15:04:05.000000000Z"

type instant struct {
	wall time.Time
	mono int64
}

func now() instant { return instant{time.Now(), monoNow()} }

func (e *emitter) since(at instant) int64 {
	if !e.started {
		return 0
	}
	return at.mono - e.origin
}

func (e *emitter) header(kind string, at instant) header {
	return header{Schema: Schema, Type: kind, RunID: e.runID, Program: program, Workload: e.workload, Wall: at.wall.UTC().Format(wallFormat), MonoNS: e.since(at)}
}

func (e *emitter) write(v any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.enc.Encode(v)
}

func build() string { return buildinfo.Version() }
