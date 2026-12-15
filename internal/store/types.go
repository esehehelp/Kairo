package store

import (
	"encoding/json"

	"kairo/internal/datainput"
	"kairo/internal/orchestration"
)

type ScopePath struct {
	Project string `json:"project"`
	Queue   string `json:"queue,omitempty"`
	Task    string `json:"task,omitempty"`
}

type Scope struct {
	ID          string  `json:"id"`
	Kind        string  `json:"kind"`
	ParentID    *string `json:"parent_id,omitempty"`
	ExternalKey string  `json:"external_key"`
	Admission   string  `json:"admission"`
	Generation  int64   `json:"generation"`
	CreatedAt   string  `json:"created_at"`
	UpdatedAt   string  `json:"updated_at"`
}

type ScopeSet struct {
	Project Scope  `json:"project"`
	Queue   *Scope `json:"queue,omitempty"`
	Task    *Scope `json:"task,omitempty"`
}

type ScopeFilter struct {
	Kind     string
	ParentID string
	Project  string
}

type ExclusiveRequest struct {
	Kind                       string `json:"kind"`
	Count                      int    `json:"count"`
	Device                     string `json:"device,omitempty"`
	SameNode                   bool   `json:"same_node"`
	MinTotalMemoryBytes        int64  `json:"min_total_memory_bytes"`
	MinComputeCapability       string `json:"min_compute_capability,omitempty"`
	MinObservedFreeMemoryBytes int64  `json:"min_observed_free_memory_bytes"`
	OnExternalClaim            string `json:"on_external_claim"`
	OnUnattributedActivity     string `json:"on_unattributed_activity"`
	OnStaleObservation         string `json:"on_stale_observation"`
}

type DiskRequest struct {
	Filesystem        string `json:"filesystem"`
	ReserveBytes      int64  `json:"reserve_bytes"`
	MinFreeAfterBytes int64  `json:"min_free_after_bytes"`
}

type CapacityRequest struct {
	Strength string        `json:"strength"`
	Disks    []DiskRequest `json:"disks"`
}

type ExecutionSpec struct {
	ClientRequestID        string                     `json:"client_request_id"`
	Scope                  ScopePath                  `json:"scope"`
	Argv                   []string                   `json:"argv"`
	CWD                    string                     `json:"cwd"`
	ExecutorSelector       json.RawMessage            `json:"executor_selector"`
	Persistent             bool                       `json:"persistent,omitempty"`
	PersistentStrong       bool                       `json:"persistent_strong,omitempty"`
	Checkpointable         bool                       `json:"checkpointable"`
	Preemptible            bool                       `json:"preemptible"`
	InputContinuationRef   *string                    `json:"input_continuation_ref,omitempty"`
	Exclusive              []ExclusiveRequest         `json:"exclusive"`
	Capacity               CapacityRequest            `json:"capacity"`
	Gang                   *GangSpec                  `json:"gang,omitempty"`
	Env                    map[string]string          `json:"env,omitempty"`
	ScratchTmpdir          bool                       `json:"scratch_tmpdir,omitempty"`
	Ports                  []Port                     `json:"ports,omitempty"`
	NotBefore              string                     `json:"not_before,omitempty"`
	StartBy                string                     `json:"start_by,omitempty"`
	FinishBy               string                     `json:"finish_by,omitempty"`
	Inputs                 []datainput.Input          `json:"inputs,omitempty"`
	Confine                bool                       `json:"confine,omitempty"`
	Store                  string                     `json:"store,omitempty"`
	Regenerable            bool                       `json:"regenerable,omitempty"`
	DurableOutputs         bool                       `json:"durable_outputs,omitempty"`
	SourceSnapshot         string                     `json:"source_snapshot,omitempty"`
	Image                  string                     `json:"image,omitempty"`
	Streams                []orchestration.StreamDecl `json:"streams,omitempty"`
	InputCheckpointCommand string                     `json:"input_checkpoint_command,omitempty"`
	StreamSnapshot         string                     `json:"stream_snapshot,omitempty"`
	Secrets                []string                   `json:"secrets,omitempty"`
	NodeFromInputs         bool                       `json:"node_from_inputs,omitempty"`
}

type GangSpec struct {
	Size            int        `json:"size"`
	Port            int        `json:"port,omitempty"`
	Ranks           []GangRank `json:"ranks,omitempty"`
	MaxRTTMillis    float64    `json:"max_rtt_ms,omitempty"`
	MinMiBPerSecond float64    `json:"min_mib_per_second,omitempty"`
	Metered         bool       `json:"metered,omitempty"`
}

type GangRank struct {
	Rank                   int                 `json:"rank"`
	Argv                   []string            `json:"argv,omitempty"`
	CWD                    string              `json:"cwd,omitempty"`
	ExecutorSelector       json.RawMessage     `json:"executor_selector,omitempty"`
	Env                    map[string]string   `json:"env,omitempty"`
	Exclusive              *[]ExclusiveRequest `json:"exclusive,omitempty"`
	Capacity               *CapacityRequest    `json:"capacity,omitempty"`
	InputContinuationRef   *string             `json:"input_continuation_ref,omitempty"`
	InputCheckpointCommand string              `json:"input_checkpoint_command,omitempty"`
}

type GangLaunch struct {
	GangID      string   `json:"gang_id"`
	PlacementID string   `json:"placement_id"`
	Rank        int      `json:"rank"`
	Size        int      `json:"size"`
	MasterAddr  string   `json:"master_addr"`
	MasterPort  int      `json:"master_port"`
	VNI         int      `json:"vni,omitempty"`
	Subnet      string   `json:"subnet,omitempty"`
	MTU         int      `json:"mtu,omitempty"`
	Address     string   `json:"address,omitempty"`
	Addresses   []string `json:"addresses,omitempty"`
}

type ExecutionRequest struct {
	ID                   string            `json:"id"`
	ProjectScopeID       string            `json:"project_scope_id"`
	QueueScopeID         *string           `json:"queue_scope_id,omitempty"`
	TaskScopeID          *string           `json:"task_scope_id,omitempty"`
	ClientRequestID      string            `json:"client_request_id"`
	SpecDigest           string            `json:"spec_digest"`
	State                string            `json:"state"`
	Argv                 []string          `json:"argv"`
	CWD                  string            `json:"cwd"`
	ExecutorSelector     json.RawMessage   `json:"executor_selector"`
	Persistent           bool              `json:"persistent,omitempty"`
	PersistentStrong     bool              `json:"persistent_strong,omitempty"`
	Priority             *int              `json:"priority,omitempty"`
	Checkpointable       bool              `json:"checkpointable"`
	Preemptible          bool              `json:"preemptible"`
	InputContinuationRef *string           `json:"input_continuation_ref,omitempty"`
	TerminalCause        *string           `json:"terminal_cause,omitempty"`
	SubmittedAt          string            `json:"submitted_at"`
	AuthorizedAt         *string           `json:"authorized_at,omitempty"`
	StartedAt            *string           `json:"started_at,omitempty"`
	TerminalAt           *string           `json:"terminal_at,omitempty"`
	Resources            []ResourceRequest `json:"resource_requests,omitempty"`
	Env                  map[string]string `json:"env,omitempty"`
	NotBefore            *string           `json:"not_before,omitempty"`
	StartBy              *string           `json:"start_by,omitempty"`
	FinishBy             *string           `json:"finish_by,omitempty"`
}

type ExecutionFilter struct {
	ProjectScopeID string
	ScopeID        string
	State          string
	Limit          int
	After          string
}

type ResourceRequest struct {
	ID          string          `json:"id"`
	ExecutionID string          `json:"execution_id"`
	RequestType string          `json:"request_type"`
	Kind        string          `json:"kind"`
	Quantity    int64           `json:"quantity"`
	Filesystem  string          `json:"filesystem,omitempty"`
	Constraints json.RawMessage `json:"constraints"`
	Policy      json.RawMessage `json:"policy"`
	Strength    string          `json:"strength"`
}

type Attempt struct {
	ID                string          `json:"id"`
	ExecutionID       string          `json:"execution_id"`
	State             string          `json:"state"`
	ExecutorID        string          `json:"executor_id"`
	CoordinationEpoch int64           `json:"coordination_epoch"`
	ProcessIdentity   *string         `json:"process_identity,omitempty"`
	PID               *int            `json:"pid,omitempty"`
	ExitCode          *int            `json:"exit_code,omitempty"`
	ExitSignal        *string         `json:"exit_signal,omitempty"`
	ContinuationRef   *string         `json:"continuation_ref,omitempty"`
	Progress          json.RawMessage `json:"progress,omitempty"`
	StartedAt         *string         `json:"started_at,omitempty"`
	LastHeartbeatAt   *string         `json:"last_heartbeat_at,omitempty"`
	CheckpointedAt    *string         `json:"checkpointed_at,omitempty"`
	ExitedAt          *string         `json:"exited_at,omitempty"`
	QuiescedAt        *string         `json:"quiesced_at,omitempty"`
}

type AttemptProcess struct {
	AttemptID       string  `json:"attempt_id"`
	Role            string  `json:"role"`
	Namespace       string  `json:"namespace"`
	Rank            int     `json:"rank"`
	PID             int     `json:"pid"`
	ProcessIdentity string  `json:"process_identity"`
	RegisteredAt    string  `json:"registered_at"`
	LastSeenAt      string  `json:"last_seen_at"`
	ExitedAt        *string `json:"exited_at,omitempty"`
}

type Lease struct {
	ID                string  `json:"id"`
	ExecutionID       string  `json:"execution_id"`
	AttemptID         *string `json:"attempt_id,omitempty"`
	ExecutorID        string  `json:"executor_id"`
	CoordinationEpoch int64   `json:"coordination_epoch"`
	State             string  `json:"state"`
	CreatedAt         string  `json:"created_at"`
	ExpiresAt         *string `json:"expires_at,omitempty"`
}

type Command struct {
	ID            string          `json:"id"`
	ExecutionID   string          `json:"execution_id"`
	AttemptID     string          `json:"attempt_id"`
	Kind          string          `json:"kind"`
	Origin        string          `json:"origin"`
	Reason        string          `json:"reason"`
	State         string          `json:"state"`
	DeliveryCount int             `json:"delivery_count"`
	CreatedAt     string          `json:"created_at"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	Snapshot      *CheckpointSnap `json:"snapshot,omitempty"`
	InSnapshotOf  *CheckpointSnap `json:"in_snapshot_of,omitempty"`
	AttemptEnded  bool            `json:"attempt_ended,omitempty"`
}

type PauseOperation struct {
	ID              string          `json:"id"`
	ScopeID         string          `json:"scope_id"`
	ScopeGeneration int64           `json:"scope_generation"`
	RequestID       string          `json:"request_id"`
	Actor           string          `json:"actor"`
	State           string          `json:"state"`
	Detail          json.RawMessage `json:"detail"`
	CreatedAt       string          `json:"created_at"`
	UpdatedAt       string          `json:"updated_at"`
	Force           *ForceStopSpec  `json:"force,omitempty"`
}

type ForceStopSpec struct {
	GraceSeconds int    `json:"grace_seconds"`
	Reason       string `json:"reason"`
}

type ForceStop struct {
	ExecutionID  string          `json:"execution_id"`
	OperationID  string          `json:"operation_id"`
	AttemptID    *string         `json:"attempt_id,omitempty"`
	ExecutorID   *string         `json:"executor_id,omitempty"`
	GraceSeconds int             `json:"grace_seconds"`
	State        string          `json:"state"`
	Detail       json.RawMessage `json:"detail"`
	RequestedAt  string          `json:"requested_at"`
	SignalledAt  *string         `json:"signalled_at,omitempty"`
	TerminatedAt *string         `json:"terminated_at,omitempty"`
}

type ForceStopOrder struct {
	AttemptID        string  `json:"attempt_id"`
	ExecutionID      string  `json:"execution_id"`
	PID              *int    `json:"pid"`
	ProcessIdentity  *string `json:"process_identity"`
	State            string  `json:"state"`
	GraceSeconds     int     `json:"grace_seconds"`
	KillAfterSeconds float64 `json:"kill_after_seconds"`
}

type PauseTarget struct {
	OperationID   string  `json:"operation_id"`
	ExecutionID   string  `json:"execution_id"`
	AttemptID     *string `json:"attempt_id,omitempty"`
	LeaseID       *string `json:"lease_id,omitempty"`
	CommandID     *string `json:"command_id,omitempty"`
	State         string  `json:"state"`
	BlockerReason *string `json:"blocker_reason,omitempty"`
	UpdatedAt     string  `json:"updated_at"`
}

type CoordinationEvent struct {
	Sequence          int64           `json:"sequence"`
	EventType         string          `json:"event_type"`
	ProjectScopeID    *string         `json:"project_scope_id,omitempty"`
	AggregateType     string          `json:"aggregate_type"`
	AggregateID       string          `json:"aggregate_id"`
	CoordinationEpoch *int64          `json:"coordination_epoch,omitempty"`
	Payload           json.RawMessage `json:"payload"`
	CreatedAt         string          `json:"created_at"`
}

type EventFilter struct {
	ProjectScopeID string
	AfterSequence  int64
	Limit          int
}

type PauseOperationFilter struct {
	ScopeID    string
	Unfinished bool
	Limit      int
}

type PauseTargetUpdate struct {
	AttemptID     *string
	LeaseID       *string
	CommandID     *string
	State         string
	BlockerReason *string
}
