// Package execution parses the one-shot execution request format accepted by
// the Kairo CLI.  It deliberately contains no workflow or retry semantics.
package execution

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/BurntSushi/toml"

	"kairo/internal/datainput"
	"kairo/internal/envspec"
	"kairo/internal/instant"
)

type Manifest struct {
	SchemaVersion   int      `toml:"schema_version" json:"schema_version"`
	ClientRequestID string   `toml:"client_request_id" json:"client_request_id"`
	Project         string   `toml:"project" json:"project"`
	Queue           string   `toml:"queue" json:"queue,omitempty"`
	Task            string   `toml:"task" json:"task,omitempty"`
	Argv            []string `toml:"argv" json:"argv"`
	// Image is the image the execution runs in, pinned to its digest
	// (registry/repository@sha256:...); every executor runs containers.
	Image string `toml:"image" json:"image,omitempty"`
	CWD   string `toml:"cwd" json:"cwd"`
	// Priority is no longer used: read only to say so (Warnings), cleared
	// before the digest.
	Priority             *int               `toml:"priority" json:"priority,omitempty"`
	Checkpointable       bool               `toml:"checkpointable" json:"checkpointable"`
	Preemptible          bool               `toml:"preemptible" json:"preemptible"`
	InputContinuationRef *string            `toml:"input_continuation_ref" json:"input_continuation_ref,omitempty"`
	Executor             ExecutorSelector   `toml:"executor" json:"executor"`
	Exclusive            []ExclusiveRequest `toml:"exclusive" json:"exclusive"`
	Capacity             CapacityRequest    `toml:"capacity" json:"capacity"`
	// Env is [env], added to the attempt's environment. Absent from the JSON
	// when empty, so the digest of a manifest without it does not change.
	Env map[string]string `toml:"env" json:"env,omitempty"`
	// ScratchTmpdir points TMPDIR, TMP and TEMP at the attempt's scratch
	// directory when it has one. Absent from the JSON
	// when false.
	ScratchTmpdir bool `toml:"scratch_tmpdir" json:"scratch_tmpdir,omitempty"`
	// NotBefore, StartBy and FinishBy are as in a task's [tasks.execution]
	// (orchestration.Execution). Absent from the JSON when unset.
	NotBefore instant.Instant `toml:"not_before" json:"not_before,omitempty"`
	StartBy   instant.Instant `toml:"start_by" json:"start_by,omitempty"`
	FinishBy  instant.Instant `toml:"finish_by" json:"finish_by,omitempty"`
	// Inputs are [[inputs]] as in a task's execution (data or object only:
	// a task input is for tasks of a project). Absent from the JSON when
	// empty.
	Inputs []datainput.Input `toml:"inputs" json:"inputs,omitempty"`
	// Confine: the attempt may write only to its scratch, its run's output
	// directory and its project's cache directory (executor/confine*.go);
	// the daemon's data policy can confine every execution from a time on.
	// Absent from the JSON when false.
	Confine bool `toml:"confine" json:"confine,omitempty"`
	// Store names the volatile store (Machine declaration) its attempts'
	// scratch, run output and cache directories go on, instead of the first
	// its executor serves; the execution is planned onto that store's node.
	// Absent from the JSON when empty.
	Store string `toml:"store" json:"store,omitempty"`
}

type ExecutorSelector struct {
	Labels map[string]string `toml:"labels" json:"labels"`
}

type ExclusiveRequest struct {
	Kind                       string `toml:"kind" json:"kind"`
	Count                      int    `toml:"count" json:"count"`
	SameNode                   bool   `toml:"same_node" json:"same_node"`
	MinTotalMemoryBytes        int64  `toml:"min_total_memory_bytes" json:"min_total_memory_bytes"`
	MinObservedFreeMemoryBytes int64  `toml:"min_observed_free_memory_bytes" json:"min_observed_free_memory_bytes"`
	OnExternalClaim            string `toml:"on_external_claim" json:"on_external_claim"`
	OnUnattributedActivity     string `toml:"on_unattributed_activity" json:"on_unattributed_activity"`
	OnStaleObservation         string `toml:"on_stale_observation" json:"on_stale_observation"`
}

type CapacityRequest struct {
	CPUMillis int64 `toml:"cpu_millis" json:"cpu_millis"`
	// CPUMillisMin is the least of CPUMillis the execution keeps: finite
	// executions may be admitted on the rest, slowing it down.
	CPUMillisMin int64         `toml:"cpu_millis_min" json:"cpu_millis_min,omitempty"`
	RAMBytes     int64         `toml:"ram_bytes" json:"ram_bytes"`
	Strength     string        `toml:"strength" json:"strength"`
	Disks        []DiskRequest `toml:"disks" json:"disks"`
}

type DiskRequest struct {
	Filesystem        string `toml:"filesystem" json:"filesystem"`
	ReserveBytes      int64  `toml:"reserve_bytes" json:"reserve_bytes"`
	MinFreeAfterBytes int64  `toml:"min_free_after_bytes" json:"min_free_after_bytes"`
}

type Validated struct {
	Manifest   Manifest
	Normalized []byte
	Digest     string
	// Warnings: what the manifest says that Kairo no longer reads.
	Warnings []string
}

func Parse(source []byte) (Validated, error) {
	var manifest Manifest
	metadata, err := toml.Decode(string(source), &manifest)
	if err != nil {
		return Validated{}, fmt.Errorf("parse TOML: %w", err)
	}
	if undecoded := metadata.Undecoded(); len(undecoded) != 0 {
		return Validated{}, fmt.Errorf("unknown execution field %q", undecoded[0].String())
	}
	if err := normalizeAndValidate(&manifest); err != nil {
		return Validated{}, err
	}
	var warnings []string
	if manifest.Priority != nil {
		warnings = append(warnings, "priority is no longer used (Kairo orders waiting work itself); remove it")
		manifest.Priority = nil
	}
	normalized, err := json.Marshal(manifest)
	if err != nil {
		return Validated{}, err
	}
	sum := sha256.Sum256(normalized)
	return Validated{Manifest: manifest, Normalized: normalized, Digest: hex.EncodeToString(sum[:]), Warnings: warnings}, nil
}

func normalizeAndValidate(m *Manifest) error {
	if m.SchemaVersion != 2 {
		return fmt.Errorf("schema_version must be 2, got %d", m.SchemaVersion)
	}
	if strings.TrimSpace(m.ClientRequestID) == "" {
		return errors.New("client_request_id is required")
	}
	if strings.TrimSpace(m.Project) == "" {
		return errors.New("project is required")
	}
	if m.Task != "" && strings.TrimSpace(m.Queue) == "" {
		return errors.New("task scope requires queue")
	}
	if len(m.Argv) == 0 || strings.TrimSpace(m.Argv[0]) == "" {
		return errors.New("argv is required")
	}
	if strings.TrimSpace(m.CWD) == "" {
		return errors.New("cwd is required")
	}
	if m.Preemptible && !m.Checkpointable {
		return errors.New("preemptible execution must be checkpointable")
	}
	if err := instant.CheckOrder(string(m.NotBefore), string(m.StartBy), string(m.FinishBy)); err != nil {
		return err
	}
	if err := datainput.Validate(m.Inputs, false); err != nil {
		return err
	}
	if m.Executor.Labels == nil {
		m.Executor.Labels = map[string]string{}
	}
	if m.Exclusive == nil {
		m.Exclusive = []ExclusiveRequest{}
	}
	for i := range m.Exclusive {
		r := &m.Exclusive[i]
		if r.Kind != "gpu" || r.Count < 1 {
			return errors.New("exclusive requests must be positive GPU requests")
		}
		if r.MinTotalMemoryBytes < 0 || r.MinObservedFreeMemoryBytes < 0 {
			return errors.New("exclusive memory constraints cannot be negative")
		}
		if r.OnExternalClaim == "" {
			r.OnExternalClaim = "wait"
		}
		if r.OnUnattributedActivity == "" {
			r.OnUnattributedActivity = "wait"
		}
		if r.OnStaleObservation == "" {
			r.OnStaleObservation = "wait"
		}
		if !oneOf(r.OnExternalClaim, "wait", "fail") ||
			!oneOf(r.OnUnattributedActivity, "wait", "fail", "allow") ||
			!oneOf(r.OnStaleObservation, "wait", "fail") {
			return errors.New("invalid GPU conflict policy")
		}
	}
	if m.Capacity.Strength == "" {
		m.Capacity.Strength = "admitted"
	}
	if m.Capacity.Strength != "admitted" {
		return errors.New("only admitted capacity is supported")
	}
	if m.Capacity.CPUMillis < 0 || m.Capacity.RAMBytes < 0 {
		return errors.New("capacity cannot be negative")
	}
	if m.Capacity.CPUMillisMin < 0 || m.Capacity.CPUMillisMin > m.Capacity.CPUMillis {
		return errors.New("cpu_millis_min must be between 0 and cpu_millis")
	}
	for _, disk := range m.Capacity.Disks {
		if strings.TrimSpace(disk.Filesystem) == "" || disk.ReserveBytes < 0 || disk.MinFreeAfterBytes < 0 {
			return errors.New("invalid disk request")
		}
	}
	var err error
	m.Env, err = envspec.Normalize(m.Env, len(m.Exclusive) != 0)
	return err
}

func oneOf(value string, values ...string) bool {
	for _, candidate := range values {
		if value == candidate {
			return true
		}
	}
	return false
}
