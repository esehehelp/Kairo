package store

import "encoding/json"

type Node struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	OS           string          `json:"os"`
	Architecture string          `json:"architecture"`
	Attributes   json.RawMessage `json:"attributes"`
	Enabled      bool            `json:"enabled"`
	BootedAt     *string         `json:"-"`
}

type Executor struct {
	ID             string          `json:"id"`
	NodeID         string          `json:"node_id"`
	Kind           string          `json:"kind"`
	Attributes     json.RawMessage `json:"attributes"`
	Enabled        bool            `json:"enabled"`
	LastSeenAt     *string         `json:"last_seen_at,omitempty"`
	SnapshotChains bool            `json:"snapshot_chains,omitempty"`
}

type ResourceInstance struct {
	ID                    string          `json:"id"`
	NodeID                string          `json:"node_id"`
	ProviderID            string          `json:"provider_id"`
	Kind                  string          `json:"kind"`
	StableIdentity        string          `json:"stable_identity"`
	Binding               json.RawMessage `json:"binding"`
	Attributes            json.RawMessage `json:"attributes"`
	AdminState            string          `json:"admin_state"`
	QuarantineReason      *string         `json:"quarantine_reason,omitempty"`
	DeclaredNodeID        *string         `json:"declared_node_id,omitempty"`
	DerivedState          string          `json:"derived_state"`
	ObservationAgeSeconds *float64        `json:"observation_age_seconds,omitempty"`
	NodeDisabled          bool            `json:"node_disabled,omitempty"`
	ProcessesUnknown      bool            `json:"processes_unknown,omitempty"`
}

const ProcessesNotRead = "unknown"

func ProcessesUnknown(evidence json.RawMessage) bool {
	var e struct {
		Processes string `json:"processes"`
	}
	return json.Unmarshal(evidence, &e) == nil && e.Processes == ProcessesNotRead
}

type Observation struct {
	ResourceID   string          `json:"resource_id"`
	ObservedAt   string          `json:"observed_at"`
	ValidUntil   string          `json:"valid_until"`
	TotalBytes   *int64          `json:"total_bytes,omitempty"`
	FreeBytes    *int64          `json:"free_bytes,omitempty"`
	Utilization  *float64        `json:"utilization,omitempty"`
	TemperatureC *float64        `json:"temperature_c,omitempty"`
	Evidence     json.RawMessage `json:"evidence"`
	Device       *DeviceSample   `json:"device,omitempty"`
}

type ExternalClaim struct {
	ID              string          `json:"id"`
	ResourceID      string          `json:"resource_id"`
	ClaimKind       string          `json:"claim_kind"`
	ProcessIdentity *string         `json:"process_identity,omitempty"`
	Evidence        json.RawMessage `json:"evidence"`
	FirstObservedAt string          `json:"first_observed_at"`
	LastObservedAt  string          `json:"last_observed_at"`
	ClearedAt       *string         `json:"cleared_at,omitempty"`
	AttemptID       string          `json:"attempt_id,omitempty"`
	Ancestors       []string        `json:"ancestors,omitempty"`
}
