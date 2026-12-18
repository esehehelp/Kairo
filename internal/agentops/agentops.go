package agentops

import (
	"encoding/json"

	"kairo/internal/loader"
	"kairo/internal/machine"
	"kairo/internal/store"
)

type Observe int

const (
	Allowed Observe = iota
	Empty
	Refused
)

type Op[Req, Resp any] struct {
	Name    string
	Observe Observe
	Empty   Resp
	MaxBody int64
}

const MaxIdentityList = 64 << 20

type Named interface{ OpName() string }

func (o Op[Req, Resp]) OpName() string { return o.Name }

func (o Op[Req, Resp]) NewRequest() any { return new(Req) }

type OK struct {
	OK bool `json:"ok"`
}

type (
	ExecutorRequest struct {
		ExecutorID string `json:"executor_id"`
	}
	AttemptsAbsentRequest struct {
		ExecutorID string                `json:"executor_id"`
		Absent     []store.AbsentAttempt `json:"absent"`
	}
	NodeRequest struct {
		NodeID string `json:"node_id"`
	}
	LeaseRequest struct {
		LeaseID string `json:"lease_id"`
		Epoch   int64  `json:"epoch"`
		Reason  string `json:"reason,omitempty"`
	}
	AttemptRequest struct {
		AttemptID string `json:"attempt_id"`
	}
	AttemptLeaseRequest struct {
		AttemptID string `json:"attempt_id"`
		LeaseID   string `json:"lease_id"`
		Epoch     int64  `json:"epoch"`
	}
)

type (
	Provider struct {
		ID   string `json:"id"`
		Kind string `json:"kind"`
	}
	RegisterRequest struct {
		Node          store.Node             `json:"node"`
		Executors     []store.Executor       `json:"executors"`
		Providers     []Provider             `json:"providers"`
		UptimeSeconds *float64               `json:"uptime_seconds,omitempty"`
		Adopt         []store.AdoptedAttempt `json:"adopt,omitempty"`
		Absent        []store.AbsentAttempt  `json:"absent,omitempty"`
		Build         string                 `json:"build,omitempty"`
	}
	RegisterAnswer struct {
		StaleLeases   map[string]int `json:"stale_leases"`
		Adopted       []string       `json:"adopted"`
		NodeExecutors []string       `json:"node_executors,omitempty"`
		NodeAttempts  []string       `json:"node_attempts,omitempty"`
	}
	ObservationRequest struct {
		ProviderID   string                   `json:"provider_id"`
		Resources    []store.ResourceInstance `json:"resources"`
		Observations []store.Observation      `json:"observations"`
		Claims       []store.ExternalClaim    `json:"claims"`
		SentAt       string                   `json:"sent_at,omitempty"`
	}
)

type (
	ReservationAnswer struct {
		Reservation *store.Reservation `json:"reservation"`
	}
	CommandsAnswer struct {
		Commands []string `json:"commands"`
	}
	UnlaunchedRequest struct {
		ExecutorID       string  `json:"executor_id"`
		OlderThanSeconds float64 `json:"older_than_seconds"`
	}
	LeasesAnswer struct {
		Leases []store.UnlaunchedLease `json:"leases"`
	}
	AuthorizeRequest struct {
		Reservation store.Reservation `json:"reservation"`
	}
	LaunchAnswer struct {
		Launch *store.Launch `json:"launch"`
	}
	ActivateRequest struct {
		AttemptID       string `json:"attempt_id"`
		LeaseID         string `json:"lease_id"`
		Epoch           int64  `json:"epoch"`
		Token           string `json:"token"`
		PID             int    `json:"pid"`
		ProcessIdentity string `json:"process_identity"`
	}
)

type (
	LogPathsRequest struct {
		AttemptID  string `json:"attempt_id"`
		Epoch      int64  `json:"epoch"`
		StdoutPath string `json:"stdout_path"`
		StderrPath string `json:"stderr_path"`
	}
	LogProblemRequest struct {
		AttemptID string           `json:"attempt_id"`
		Problem   store.LogProblem `json:"problem"`
	}
	ProcessExitedRequest struct {
		AttemptID string `json:"attempt_id"`
		Role      string `json:"role"`
		Rank      int    `json:"rank"`
		Identity  string `json:"identity"`
	}
	TerminalRequest struct {
		AttemptID  string `json:"attempt_id"`
		LeaseID    string `json:"lease_id"`
		Epoch      int64  `json:"epoch"`
		ExitCode   int    `json:"exit_code"`
		ExitSignal string `json:"exit_signal"`
	}
	CandidatesAnswer struct {
		Candidates []store.QuiescenceCandidate `json:"candidates"`
	}
	TerminationsAnswer struct {
		Terminations []store.QuarantineTermination `json:"terminations"`
	}
	ForceStopOrdersAnswer struct {
		Orders []store.ForceStopOrder `json:"orders"`
	}
	ForceStopAck struct {
		AttemptID string          `json:"attempt_id"`
		Phase     string          `json:"phase"`
		Detail    json.RawMessage `json:"detail,omitempty"`
	}
	AttemptUsage struct {
		AttemptID        string `json:"attempt_id"`
		RAMBytes         *int64 `json:"ram_bytes"`
		DiskWrittenBytes *int64 `json:"disk_written_bytes"`
		CPUMillis        *int64 `json:"cpu_millis,omitempty"`
		CPUPeakMillis    *int64 `json:"cpu_peak_millis,omitempty"`
		CPUTimeMillis    *int64 `json:"cpu_time_ms,omitempty"`
		CPUCoveredMillis *int64 `json:"cpu_covered_ms,omitempty"`
		RAMHeldBytes     *int64 `json:"ram_held_bytes,omitempty"`
		RAMHeldPeakBytes *int64 `json:"ram_held_peak_bytes,omitempty"`
	}
	AttemptStreams struct {
		AttemptID string                `json:"attempt_id"`
		Streams   []store.AttemptStream `json:"streams"`
	}
)

type (
	StoresAnswer struct {
		Stores []machine.Store `json:"stores"`
	}
	DeclareRequest struct {
		NodeID      string               `json:"node_id"`
		Declaration *machine.Declaration `json:"declaration,omitempty"`
		Hash        string               `json:"hash"`
		ReadError   string               `json:"read_error,omitempty"`
		Absent      bool                 `json:"absent,omitempty"`
		DryRun      bool                 `json:"dry_run,omitempty"`
	}
	StoreObservationRequest struct {
		Observation store.StoreObservation `json:"observation"`
	}
	StoreObservationAnswer struct {
		OK          bool     `json:"ok"`
		RemovePacks []string `json:"remove_packs,omitempty"`
	}
	AttemptScratchRequest struct {
		Scratch store.AttemptScratch `json:"scratch"`
	}
	ScratchAnswer struct {
		Scratch []store.ScratchSettlement `json:"scratch"`
	}
	SettleScratchRequest struct {
		Settled store.ScratchSettled `json:"settled"`
	}
	RunOutputRequest struct {
		Output store.RunOutput `json:"output"`
	}
	PacksAnswer struct {
		Packs []store.PackOrder `json:"packs"`
	}
	RecordPackRequest struct {
		Made store.PackMade `json:"made"`
	}
	CopiesAnswer struct {
		Copies []store.CopyOrder `json:"copies"`
	}
	RecordCopyRequest struct {
		Made store.CopyMade `json:"made"`
	}
	ObjectStoreRequest struct {
		ExecutorID string `json:"executor_id"`
		ObjectID   string `json:"object_id"`
		StoreID    string `json:"store_id"`
	}
	AbandonCopyRequest struct {
		ExecutorID string `json:"executor_id"`
		ObjectID   string `json:"object_id"`
		StoreID    string `json:"store_id"`
		Reserved   string `json:"reserved"`
	}
	RawPlacedRequest struct {
		ExecutorID string      `json:"executor_id"`
		StoreID    string      `json:"store_id"`
		Root       string      `json:"root"`
		File       loader.File `json:"file"`
	}
	RawIdentityRequest struct {
		ExecutorID string `json:"executor_id"`
		URL        string `json:"url"`
	}
	RawIdentityAnswer struct {
		File  loader.File `json:"file"`
		Found bool        `json:"found"`
	}
	RawSourcesAnswer struct {
		Sources []store.RawSource `json:"sources"`
	}
	RawReadRequest struct {
		NodeID string `json:"node_id"`
		SHA256 string `json:"sha256"`
		Token  string `json:"token"`
	}
	ObjectSourcesAnswer struct {
		Sources store.ObjectFileSources `json:"sources"`
	}
	ObjectReadRequest struct {
		NodeID   string `json:"node_id"`
		ObjectID string `json:"object_id"`
		Path     string `json:"path"`
		Token    string `json:"token"`
	}
	ObjectReadAnswer struct {
		Read store.ObjectRead `json:"read"`
	}
	DatabaseCheckRequest struct {
		Check store.DatabaseCheck `json:"check"`
	}
	DatabaseCheckAnswer struct {
		Result store.DatabaseCheckResult `json:"result"`
	}
	RawRecordsRequest struct {
		ExecutorID string             `json:"executor_id"`
		Count      store.RecordsCount `json:"count"`
	}
	KeepIdentityRequest struct {
		ExecutorID string `json:"executor_id"`
		ObjectID   string `json:"object_id"`
		StoreID    string `json:"store_id"`
		List       string `json:"list"`
	}
	SupersessionRequest struct {
		ExecutorID string   `json:"executor_id"`
		ObjectID   string   `json:"object_id"`
		StoreID    string   `json:"store_id"`
		Later      []string `json:"later,omitempty"`
		Dropped    int      `json:"dropped,omitempty"`
		Covered    bool     `json:"covered"`
	}
	RemovalsAnswer struct {
		Removals []store.CheckpointRemoval `json:"removals"`
	}
	SettleRemovalRequest struct {
		Settled store.RemovalSettled `json:"settled"`
	}
	AbandonPackRequest struct {
		ExecutorID string `json:"executor_id"`
		ObjectID   string `json:"object_id"`
		Reason     string `json:"reason"`
	}
	EngineHealthRequest struct {
		ExecutorID string `json:"executor_id"`
		Problem    string `json:"problem,omitempty"`
	}
	PackProblemRequest struct {
		ExecutorID string `json:"executor_id"`
		ObjectID   string `json:"object_id"`
		Problem    string `json:"problem"`
	}
	InPlaceSourcesAnswer struct {
		Sources []store.InPlaceSource `json:"sources"`
	}
	InputPathRequest struct {
		ExecutorID string `json:"executor_id"`
		ObjectID   string `json:"object_id"`
		Path       string `json:"path"`
	}
	InventoryRequest struct {
		Listing store.DurableListing `json:"listing"`
	}
	AdoptCopiesRequest struct {
		ExecutorID string              `json:"executor_id"`
		StoreID    string              `json:"store_id"`
		Root       string              `json:"root"`
		Copies     []store.AdoptedCopy `json:"copies"`
	}
	AdoptedAnswer struct {
		Adopted int `json:"adopted"`
	}
	FetchesAnswer struct {
		Fetches []store.FetchOrder `json:"fetches"`
	}
	RecordFetchRequest struct {
		Made store.FetchMade `json:"made"`
	}
	RefuseFetchRequest struct {
		Refused store.FetchRefused `json:"refused"`
	}
	DeletionsAnswer struct {
		Deletions []store.DeletionOrder `json:"deletions"`
	}
	SettleDeletionRequest struct {
		Settled store.ObjectDeletion `json:"settled"`
	}
	SourceIDsAnswer struct {
		Sources []string `json:"sources"`
	}
	EvictionsRequest struct {
		ExecutorID string           `json:"executor_id"`
		RawWanted  map[string]int64 `json:"raw_wanted,omitempty"`
	}
	EvictionsAnswer struct {
		Evictions []store.EvictionOrder `json:"evictions"`
	}
	SettleEvictionRequest struct {
		Settled store.EvictionSettled `json:"settled"`
	}
	ScrubsAnswer struct {
		Scrubs []store.ScrubOrder `json:"scrubs"`
	}
	RecordScrubRequest struct {
		Result store.ScrubResult `json:"result"`
	}
	PackReadRequest struct {
		NodeID   string `json:"node_id"`
		ObjectID string `json:"object_id"`
		Token    string `json:"token"`
	}
	PackReadAnswer struct {
		Read store.PackRead `json:"read"`
	}
	ServiceAuthorizeRequest struct {
		NodeID    string `json:"node_id"`
		AttemptID string `json:"attempt_id"`
		HostPort  int    `json:"host_port"`
		Token     string `json:"token"`
	}
	ServiceAuthorizeAnswer struct {
		Target string `json:"target"`
	}
)

type (
	NetBenchesRequest struct {
		NodeID string `json:"node_id"`
	}
	NetBenchesAnswer struct {
		Benches []store.NetBench `json:"benches"`
	}
	NetBenchRequest struct {
		NodeID string `json:"node_id"`
		RunID  string `json:"run_id"`
	}
	NetBenchStatusAnswer struct {
		Status store.BenchStatus `json:"status"`
	}
	NetBenchStartRequest struct {
		NodeID string           `json:"node_id"`
		RunID  string           `json:"run_id"`
		Start  store.BenchStart `json:"start"`
	}
	NetBenchPointsRequest struct {
		NodeID string             `json:"node_id"`
		RunID  string             `json:"run_id"`
		Points []store.BenchPoint `json:"points"`
	}
	NetBenchKindRequest struct {
		NodeID    string               `json:"node_id"`
		RunID     string               `json:"run_id"`
		Kind      string               `json:"kind"`
		Reference store.BenchReference `json:"reference"`
	}
	NetBenchFinishRequest struct {
		NodeID string            `json:"node_id"`
		RunID  string            `json:"run_id"`
		Finish store.BenchFinish `json:"finish"`
	}
	NetBenchAuthorizeRequest struct {
		NodeID string `json:"node_id"`
		RunID  string `json:"run_id"`
		Token  string `json:"token"`
	}
)

type (
	ControllerRegisterRequest struct {
		Node    store.Node `json:"node"`
		Version string     `json:"version"`
	}
	ControllerRegisterAnswer struct {
		OK      bool   `json:"ok"`
		Version string `json:"version"`
	}
	DevicesAnswer struct {
		Devices []store.ControlledDevice `json:"devices"`
	}
	DeviceReportRequest struct {
		NodeID  string               `json:"node_id"`
		Reports []store.DeviceReport `json:"reports"`
	}
	SkippedAnswer struct {
		Skipped []string `json:"skipped"`
	}
	TrimsAnswer struct {
		Trims []store.TrimOrder `json:"trims"`
	}
	RecordTrimRequest struct {
		NodeID string         `json:"node_id"`
		Done   store.TrimDone `json:"done"`
	}
	DeviceSamplesRequest struct {
		NodeID  string                   `json:"node_id"`
		Samples []store.ControllerSample `json:"samples"`
	}
)

var (
	Register             = Op[RegisterRequest, RegisterAnswer]{Name: "register", Observe: Allowed}
	Observations         = Op[ObservationRequest, OK]{Name: "observations", Observe: Allowed}
	ReserveNext          = Op[ExecutorRequest, ReservationAnswer]{Name: "reserve-next", Observe: Empty, Empty: ReservationAnswer{}}
	EnsurePreemption     = Op[ExecutorRequest, CommandsAnswer]{Name: "ensure-preemption", Observe: Empty, Empty: CommandsAnswer{Commands: []string{}}}
	AttemptsAbsent       = Op[AttemptsAbsentRequest, OK]{Name: "attempts-absent", Observe: Refused}
	Stores               = Op[NodeRequest, StoresAnswer]{Name: "stores", Observe: Empty, Empty: StoresAnswer{Stores: []machine.Store{}}}
	Declare              = Op[DeclareRequest, store.DeclareResult]{Name: "declare", Observe: Refused}
	StoreObservation     = Op[StoreObservationRequest, StoreObservationAnswer]{Name: "store-observation", Observe: Allowed}
	AttemptScratch       = Op[AttemptScratchRequest, OK]{Name: "attempt-scratch", Observe: Refused}
	ScratchToSettle      = Op[ExecutorRequest, ScratchAnswer]{Name: "scratch-to-settle", Observe: Empty, Empty: ScratchAnswer{Scratch: []store.ScratchSettlement{}}}
	SettleScratch        = Op[SettleScratchRequest, OK]{Name: "settle-scratch", Observe: Refused}
	RunOutput            = Op[RunOutputRequest, OK]{Name: "run-output", Observe: Refused}
	PacksToMake          = Op[ExecutorRequest, PacksAnswer]{Name: "packs-to-make", Observe: Empty, Empty: PacksAnswer{Packs: []store.PackOrder{}}}
	RecordPack           = Op[RecordPackRequest, OK]{Name: "record-pack", Observe: Refused}
	CopiesToMake         = Op[ExecutorRequest, CopiesAnswer]{Name: "copies-to-make", Observe: Empty, Empty: CopiesAnswer{Copies: []store.CopyOrder{}}}
	RecordDescribed      = Op[ObjectStoreRequest, OK]{Name: "record-described", Observe: Refused}
	AbandonCopy          = Op[AbandonCopyRequest, OK]{Name: "abandon-copy", Observe: Refused}
	AbandonPack          = Op[AbandonPackRequest, OK]{Name: "abandon-pack", Observe: Refused}
	PackProblem          = Op[PackProblemRequest, OK]{Name: "pack-problem", Observe: Allowed}
	EngineHealth         = Op[EngineHealthRequest, OK]{Name: "engine-health", Observe: Allowed}
	InPlaceSources       = Op[ExecutorRequest, InPlaceSourcesAnswer]{Name: "in-place-sources", Observe: Empty, Empty: InPlaceSourcesAnswer{Sources: []store.InPlaceSource{}}}
	InputGone            = Op[InputPathRequest, OK]{Name: "input-gone", Observe: Refused}
	InputIsFile          = Op[InputPathRequest, OK]{Name: "input-is-file", Observe: Refused}
	ClaimShed            = Op[ObjectStoreRequest, OK]{Name: "claim-shed", Observe: Refused}
	KeepIdentity         = Op[KeepIdentityRequest, OK]{Name: "keep-identity", Observe: Refused, MaxBody: MaxIdentityList * 2}
	RecordSupersession   = Op[SupersessionRequest, OK]{Name: "record-supersession", Observe: Refused}
	RemovalsToMake       = Op[ExecutorRequest, RemovalsAnswer]{Name: "checkpoint-removals-to-make", Observe: Empty, Empty: RemovalsAnswer{Removals: []store.CheckpointRemoval{}}}
	SettleRemoval        = Op[SettleRemovalRequest, OK]{Name: "settle-checkpoint-removal", Observe: Refused}
	RawPlaced            = Op[RawPlacedRequest, OK]{Name: "raw-placed", Observe: Refused, MaxBody: 64 << 20}
	RawIdentity          = Op[RawIdentityRequest, RawIdentityAnswer]{Name: "raw-identity", Observe: Refused}
	RawSources           = Op[RawIdentityRequest, RawSourcesAnswer]{Name: "raw-sources", Observe: Refused}
	RawRead              = Op[RawReadRequest, PackReadAnswer]{Name: "raw-read", Observe: Refused}
	ObjectSources        = Op[RawIdentityRequest, ObjectSourcesAnswer]{Name: "object-sources", Observe: Refused}
	ObjectRead           = Op[ObjectReadRequest, ObjectReadAnswer]{Name: "object-read", Observe: Refused}
	DatabaseChecked      = Op[DatabaseCheckRequest, DatabaseCheckAnswer]{Name: "database-check", Observe: Allowed, MaxBody: 16 << 20}
	RawRecords           = Op[RawRecordsRequest, OK]{Name: "raw-records", Observe: Refused}
	InventoryDurable     = Op[InventoryRequest, store.DurableInventory]{Name: "inventory-durable", Observe: Refused}
	AdoptCopies          = Op[AdoptCopiesRequest, AdoptedAnswer]{Name: "adopt-copies", Observe: Refused}
	RecordCopy           = Op[RecordCopyRequest, OK]{Name: "record-copy", Observe: Refused}
	FetchesToMake        = Op[ExecutorRequest, FetchesAnswer]{Name: "fetches-to-make", Observe: Empty, Empty: FetchesAnswer{Fetches: []store.FetchOrder{}}}
	RecordFetch          = Op[RecordFetchRequest, OK]{Name: "record-fetch", Observe: Refused}
	RefuseFetch          = Op[RefuseFetchRequest, OK]{Name: "refuse-fetch", Observe: Refused}
	DeletionsToMake      = Op[ExecutorRequest, DeletionsAnswer]{Name: "deletions-to-make", Observe: Empty, Empty: DeletionsAnswer{Deletions: []store.DeletionOrder{}}}
	SettleDeletion       = Op[SettleDeletionRequest, OK]{Name: "settle-deletion", Observe: Refused}
	SourcesInUse         = Op[ExecutorRequest, SourceIDsAnswer]{Name: "sources-in-use", Observe: Allowed}
	EvictionsToMake      = Op[EvictionsRequest, EvictionsAnswer]{Name: "evictions-to-make", Observe: Empty, Empty: EvictionsAnswer{Evictions: []store.EvictionOrder{}}}
	SettleEviction       = Op[SettleEvictionRequest, OK]{Name: "settle-eviction", Observe: Refused}
	ScrubsToMake         = Op[ExecutorRequest, ScrubsAnswer]{Name: "scrubs-to-make", Observe: Empty, Empty: ScrubsAnswer{Scrubs: []store.ScrubOrder{}}}
	RecordScrub          = Op[RecordScrubRequest, OK]{Name: "record-scrub", Observe: Refused}
	PackRead             = Op[PackReadRequest, PackReadAnswer]{Name: "pack-read", Observe: Refused}
	ServiceAuthorize     = Op[ServiceAuthorizeRequest, ServiceAuthorizeAnswer]{Name: "service-authorize", Observe: Refused}
	NetBenches           = Op[NetBenchesRequest, NetBenchesAnswer]{Name: "net-benches", Observe: Empty, Empty: NetBenchesAnswer{Benches: []store.NetBench{}}}
	NetBenchStatus       = Op[NetBenchRequest, NetBenchStatusAnswer]{Name: "net-bench-status", Observe: Refused}
	NetBenchStart        = Op[NetBenchStartRequest, OK]{Name: "net-bench-start", Observe: Refused}
	NetBenchPoints       = Op[NetBenchPointsRequest, OK]{Name: "net-bench-points", Observe: Refused}
	NetBenchKind         = Op[NetBenchKindRequest, OK]{Name: "net-bench-kind", Observe: Refused}
	NetBenchFinish       = Op[NetBenchFinishRequest, OK]{Name: "net-bench-finish", Observe: Refused}
	NetBenchAuthorize    = Op[NetBenchAuthorizeRequest, OK]{Name: "net-bench-authorize", Observe: Refused}
	UnlaunchedLeases     = Op[UnlaunchedRequest, LeasesAnswer]{Name: "unlaunched-leases", Observe: Empty, Empty: LeasesAnswer{Leases: []store.UnlaunchedLease{}}}
	ValidateReservation  = Op[LeaseRequest, OK]{Name: "validate-reservation", Observe: Refused}
	MarkLeasePrepared    = Op[LeaseRequest, OK]{Name: "mark-lease-prepared", Observe: Refused}
	ReleaseReservation   = Op[LeaseRequest, OK]{Name: "release-reservation", Observe: Refused}
	AuthorizeLaunch      = Op[AuthorizeRequest, LaunchAnswer]{Name: "authorize-launch", Observe: Refused}
	ActivateLaunch       = Op[ActivateRequest, OK]{Name: "activate-launch", Observe: Refused}
	SetLogPaths          = Op[LogPathsRequest, OK]{Name: "set-log-paths", Observe: Allowed}
	LogProblem           = Op[LogProblemRequest, OK]{Name: "log-problem", Observe: Allowed}
	MarkProcessExited    = Op[ProcessExitedRequest, OK]{Name: "mark-process-exited", Observe: Allowed}
	RecordTerminal       = Op[TerminalRequest, OK]{Name: "record-terminal", Observe: Allowed}
	QuiescenceCandidates = Op[ExecutorRequest, CandidatesAnswer]{Name: "quiescence-candidates", Observe: Empty, Empty: CandidatesAnswer{Candidates: []store.QuiescenceCandidate{}}}
	FinalizeQuiescence   = Op[AttemptLeaseRequest, OK]{Name: "finalize-quiescence", Observe: Refused}
	QuarantineTerms      = Op[ExecutorRequest, TerminationsAnswer]{Name: "quarantine-terminations", Observe: Empty, Empty: TerminationsAnswer{Terminations: []store.QuarantineTermination{}}}
	QuarantineTerminated = Op[AttemptRequest, OK]{Name: "quarantine-terminated", Observe: Refused}
	ForceStopOrders      = Op[ExecutorRequest, ForceStopOrdersAnswer]{Name: "force-stop-orders", Observe: Empty, Empty: ForceStopOrdersAnswer{Orders: []store.ForceStopOrder{}}}
	ForceStopAcked       = Op[ForceStopAck, OK]{Name: "force-stop-ack", Observe: Refused}
	AttemptUsed          = Op[AttemptUsage, OK]{Name: "attempt-usage", Observe: Allowed}
	AttemptStreamsSaid   = Op[AttemptStreams, OK]{Name: "attempt-streams", Observe: Allowed}
	FabricSync           = Op[FabricSyncRequest, store.FabricView]{Name: "fabric", Observe: Allowed}
	FabricLinksSaid      = Op[FabricLinksRequest, OK]{Name: "fabric-links", Observe: Allowed}
)

var (
	ControllerRegister = Op[ControllerRegisterRequest, ControllerRegisterAnswer]{Name: "controller-register", Observe: Allowed}
	DeviceSettings     = Op[NodeRequest, DevicesAnswer]{Name: "device-settings", Observe: Allowed}
	DeviceReport       = Op[DeviceReportRequest, SkippedAnswer]{Name: "device-report", Observe: Allowed}
	TrimsToMake        = Op[NodeRequest, TrimsAnswer]{Name: "trims-to-make", Observe: Empty, Empty: TrimsAnswer{Trims: []store.TrimOrder{}}}
	RecordTrim         = Op[RecordTrimRequest, OK]{Name: "record-trim", Observe: Refused}
	DeviceSamples      = Op[DeviceSamplesRequest, SkippedAnswer]{Name: "device-samples", Observe: Allowed}
)

const ServicePathPrefix = "/services/"

var All = []Named{
	Register, Observations, ReserveNext, EnsurePreemption, AttemptsAbsent, Stores, Declare, StoreObservation, AttemptScratch, ScratchToSettle,
	SettleScratch, RunOutput, PacksToMake, RecordPack, CopiesToMake, RecordDescribed, AbandonCopy, AbandonPack, PackProblem, EngineHealth, InPlaceSources,
	InputGone, InputIsFile, ClaimShed, KeepIdentity, RecordSupersession, RemovalsToMake, SettleRemoval, RawPlaced, RawIdentity, RawSources, RawRead, ObjectSources, ObjectRead, DatabaseChecked, RawRecords, InventoryDurable, AdoptCopies, RecordCopy, FetchesToMake, RecordFetch, RefuseFetch,
	DeletionsToMake, SettleDeletion, SourcesInUse, EvictionsToMake, SettleEviction, ScrubsToMake, RecordScrub,
	PackRead, ServiceAuthorize, NetBenches, NetBenchStatus, NetBenchStart, NetBenchPoints, NetBenchKind, NetBenchFinish, NetBenchAuthorize, UnlaunchedLeases, ValidateReservation, MarkLeasePrepared, ReleaseReservation, AuthorizeLaunch,
	ActivateLaunch, SetLogPaths, LogProblem, MarkProcessExited, RecordTerminal, QuiescenceCandidates,
	FinalizeQuiescence, QuarantineTerms, QuarantineTerminated, ForceStopOrders, ForceStopAcked, AttemptUsed, AttemptStreamsSaid, FabricSync, FabricLinksSaid,
	ControllerRegister, DeviceSettings, DeviceReport, TrimsToMake, RecordTrim, DeviceSamples,
}

type FabricSyncRequest struct {
	NodeID string `json:"node_id"`
	store.FabricSelf
}

type FabricLinksRequest struct {
	NodeID string `json:"node_id"`
	store.FabricLinksReport
}

func UsageOf(attemptID string, u store.AttemptUsage) AttemptUsage {
	return AttemptUsage{AttemptID: attemptID, RAMBytes: u.RAMBytes, DiskWrittenBytes: u.DiskWrittenBytes, CPUMillis: u.CPUMillis,
		CPUPeakMillis: u.CPUPeakMillis, CPUTimeMillis: u.CPUTimeMillis, CPUCoveredMillis: u.CPUCoveredMillis, RAMHeldBytes: u.RAMHeldBytes, RAMHeldPeakBytes: u.RAMHeldPeakBytes}
}

func (b AttemptUsage) Usage() store.AttemptUsage {
	return store.AttemptUsage{RAMBytes: b.RAMBytes, DiskWrittenBytes: b.DiskWrittenBytes, CPUMillis: b.CPUMillis,
		CPUPeakMillis: b.CPUPeakMillis, CPUTimeMillis: b.CPUTimeMillis, CPUCoveredMillis: b.CPUCoveredMillis, RAMHeldBytes: b.RAMHeldBytes, RAMHeldPeakBytes: b.RAMHeldPeakBytes}
}
