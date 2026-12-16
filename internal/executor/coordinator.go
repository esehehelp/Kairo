package executor

import (
	"context"
	"encoding/json"
	"time"

	"kairo/internal/loader"
	"kairo/internal/machine"
	"kairo/internal/store"
)

type Coordinator interface {
	ApplyObservationBatch(ctx context.Context, providerID string, resources []store.ResourceInstance, observations []store.Observation, claims []store.ExternalClaim) error
	ReserveNext(ctx context.Context, executorID string) (*store.Reservation, error)
	EnsureRoom(ctx context.Context, executorID string) ([]string, error)
	ValidateReservation(ctx context.Context, leaseID string, epoch int64) error
	MarkLeasePrepared(ctx context.Context, leaseID string, epoch int64) error
	AuthorizeLaunch(ctx context.Context, reservation *store.Reservation) (*store.Launch, error)
	ActivateLaunch(ctx context.Context, attemptID, leaseID string, epoch int64, token string, pid int, processIdentity string) error
	SetAttemptLogPaths(ctx context.Context, attemptID string, epoch int64, stdoutPath, stderrPath string) error
	RecordAttemptLogProblem(ctx context.Context, attemptID string, problem store.LogProblem) error
	MarkAttemptProcessExited(ctx context.Context, attemptID, role string, rank int, identity string) error
	RecordTerminal(ctx context.Context, attemptID, leaseID string, epoch int64, exitCode int, exitSignal string) error
	ListQuiescenceCandidates(ctx context.Context, executorID string) ([]store.QuiescenceCandidate, error)
	FinalizeQuiescence(ctx context.Context, attemptID, leaseID string, epoch int64) error
	ReleaseReservation(ctx context.Context, leaseID string, epoch int64, reason string) error
	ListUnlaunchedLeases(ctx context.Context, executorID string, olderThan time.Duration) ([]store.UnlaunchedLease, error)
	ListQuarantineTerminations(ctx context.Context, executorID string) ([]store.QuarantineTermination, error)
	ReportAttemptsAbsent(ctx context.Context, executorID string, absent []store.AbsentAttempt) error
	MarkQuarantineTerminated(ctx context.Context, attemptID string) error
	ForceStopOrders(ctx context.Context, executorID string) ([]store.ForceStopOrder, error)
	AckForceStop(ctx context.Context, attemptID, phase string, detail json.RawMessage) error
	RecordAttemptUsage(ctx context.Context, attemptID string, u store.AttemptUsage) error
	RecordAttemptStreams(ctx context.Context, attemptID string, streams []store.AttemptStream) error
	NodeStores(ctx context.Context, nodeID string) ([]machine.Store, error)
	ObserveStore(ctx context.Context, obs store.StoreObservation) ([]string, error)
	RecordAttemptScratch(ctx context.Context, scratch store.AttemptScratch) error
	ScratchToSettle(ctx context.Context, executorID string) ([]store.ScratchSettlement, error)
	SettleScratch(ctx context.Context, settled store.ScratchSettled) error
	RecordRunOutput(ctx context.Context, out store.RunOutput) error
	PacksToMake(ctx context.Context, executorID string) ([]store.PackOrder, error)
	RecordPack(ctx context.Context, made store.PackMade) error
	CopiesToMake(ctx context.Context, executorID string) ([]store.CopyOrder, error)
	RecordCopy(ctx context.Context, made store.CopyMade) error
	RecordDescribed(ctx context.Context, executorID, objectID, storeID string) error
	AbandonCopy(ctx context.Context, executorID, objectID, storeID, reserved string) error
	RecordSupersession(ctx context.Context, executorID, objectID, storeID string, later []string, dropped int, covered bool) error
	CheckpointRemovalsToMake(ctx context.Context, executorID string) ([]store.CheckpointRemoval, error)
	SettleCheckpointRemoval(ctx context.Context, settled store.RemovalSettled) error
	AbandonPack(ctx context.Context, executorID, objectID, reason string) error
	RecordPackProblem(ctx context.Context, executorID, objectID, problem string) error
	RecordEngineHealth(ctx context.Context, executorID, problem string) error
	ClaimShed(ctx context.Context, executorID, objectID, storeID string) error
	KeepIdentity(ctx context.Context, executorID, objectID, storeID, list string) error
	RawPlaced(ctx context.Context, executorID, storeID, root string, f loader.File) error
	RawIdentity(ctx context.Context, executorID, url string) (loader.File, bool, error)
	RawRecords(ctx context.Context, executorID string, count store.RecordsCount) error
	RawSources(ctx context.Context, executorID, url string) ([]store.RawSource, error)
	AuthorizeRawRead(ctx context.Context, nodeID, sha256, token string) (store.PackRead, error)
	ObjectFileSources(ctx context.Context, executorID, url string) (store.ObjectFileSources, error)
	AuthorizeObjectRead(ctx context.Context, nodeID, objectID, path, token string) (store.ObjectRead, error)
	InputGone(ctx context.Context, executorID, objectID, path string) error
	InputIsFile(ctx context.Context, executorID, objectID, path string) error
	InPlaceSources(ctx context.Context, executorID string) ([]store.InPlaceSource, error)
	InventoryDurable(ctx context.Context, l store.DurableListing) (store.DurableInventory, error)
	AdoptCopies(ctx context.Context, executorID, storeID, root string, copies []store.AdoptedCopy) (int, error)
	FetchesToMake(ctx context.Context, executorID string) ([]store.FetchOrder, error)
	RecordFetch(ctx context.Context, made store.FetchMade) error
	RefuseFetch(ctx context.Context, refused store.FetchRefused) error
	AuthorizePackRead(ctx context.Context, nodeID, objectID, token string) (store.PackRead, error)
	AuthorizeService(ctx context.Context, nodeID, attemptID string, hostPort int, token string) (string, error)
	AuthorizeBenchNet(ctx context.Context, nodeID, runID, token string) error
	DeletionsToMake(ctx context.Context, executorID string) ([]store.DeletionOrder, error)
	SettleDeletion(ctx context.Context, settled store.ObjectDeletion) error
	EvictionsToMake(ctx context.Context, executorID string, rawWanted map[string]int64) ([]store.EvictionOrder, error)
	SettleEviction(ctx context.Context, settled store.EvictionSettled) error
	ScrubsToMake(ctx context.Context, executorID string) ([]store.ScrubOrder, error)
	RecordScrub(ctx context.Context, result store.ScrubResult) error
}

var _ Coordinator = (*store.Store)(nil)
