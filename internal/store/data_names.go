package store

import "kairo/internal/store/data"

type (
	AdoptedCopy       = data.AdoptedCopy
	RemovalSettled    = data.CheckpointRemovalSettled
	AttemptScratch    = data.AttemptScratch
	AttemptStream     = data.AttemptStream
	CheckpointRemoval = data.CheckpointRemoval
	CoverCheck        = data.CoverCheck
	LaterSnapshot     = data.LaterSnapshot
	CopyMade          = data.CopyMade
	CopyOrder         = data.CopyOrder
	CopySource        = data.CopySource
	DamagedCopy       = data.DamagedCopy
	DataObject        = data.DataObject
	DataObjectFilter  = data.DataObjectFilter
	DataPolicy        = data.DataPolicy
	DataRouteEntry    = data.DataRouteEntry
	DataRoutesFilter  = data.DataRoutesFilter
	DataRoutesResult  = data.DataRoutesResult
	DataValuesFilter  = data.DataValuesFilter
	DataValuesResult  = data.DataValuesResult
	DeletionOrder     = data.DeletionOrder
	DropRequest       = data.DropRequest
	DroppedObject     = data.DroppedObject
	DurableInventory  = data.DurableInventory
	DurableListing    = data.DurableListing
	EvictionOrder     = data.EvictionOrder
	EvictionSettled   = data.EvictionSettled
	FetchMade         = data.FetchMade
	ForgetRequest     = data.ForgetRequest
	ForgetResult      = data.ForgetResult
	ForgottenObject   = data.ForgottenObject
	ForgottenRecords  = data.ForgottenRecords
	FetchRefused      = data.FetchRefused
	FetchOrder        = data.FetchOrder
	FetchPart         = data.FetchPart
	FetchRequest      = data.FetchRequest
	FetchedObject     = data.FetchedObject
	ImportRequest     = data.ImportRequest
	ImportedObject    = data.ImportedObject
	InPlaceSource     = data.InPlaceSource
	KeptScratch       = data.KeptScratch
	LaunchInput       = data.LaunchInput
	LaunchStream      = data.LaunchStream
	ObjectDeletion    = data.ObjectDeletion
	ObjectDescription = data.ObjectDescription
	PackMade          = data.PackMade
	PackOrder         = data.PackOrder
	PackRead          = data.PackRead
	PlacementStatus   = data.PlacementStatus
	RawSource         = data.RawSource
	ObjectFileSources = data.ObjectFileSources
	ObjectFileList    = data.ObjectFileList
	ObjectFileSource  = data.ObjectFileSource
	ObjectFilePlace   = data.ObjectFilePlace
	ObjectRead        = data.ObjectRead
	RecordsCount      = data.RecordsCount
	ReleaseRequest    = data.ReleaseRequest
	ReleasedSource    = data.ReleasedSource
	RouteLaneSummary  = data.RouteLaneSummary
	RunOutput         = data.RunOutput
	ScratchSettled    = data.ScratchSettled
	ScratchSettlement = data.ScratchSettlement
	ScrubOrder        = data.ScrubOrder
	ScrubResult       = data.ScrubResult
	StoreChange       = data.StoreChange
	StoreObservation  = data.StoreObservation
	StoreStatus       = data.StoreStatus
	TrimDone          = data.TrimDone
	TrimOrder         = data.TrimOrder
	ValueScore        = data.ValueScore
)

const (
	DescriptionFormat        = data.DescriptionFormat
	DefaultCASThresholdBytes = data.DefaultCASThresholdBytes
	DefaultEvictionHalfLife  = data.DefaultEvictionHalfLife
	LaneCheckpointChain      = data.LaneCheckpointChain
	LaneComputeBacked        = data.LaneComputeBacked
	LaneDurableRetained      = data.LaneDurableRetained
	EvictCache               = data.EvictCache
	EvictPlacement           = data.EvictPlacement
	EvictRaw                 = data.EvictRaw
	EvictTemporal            = data.EvictTemporal
	EvictionPolicyLRU        = data.EvictionPolicyLRU
	EvictionPolicyValue      = data.EvictionPolicyValue
	ObjectImport             = data.ObjectImport
	ObjectOutput             = data.ObjectOutput
	ObjectOutputMove         = data.ObjectOutputMove
	ObjectRunSnapshot        = data.ObjectRunSnapshot
	ObjectScratch            = data.ObjectScratch
	RemovalKept              = data.RemovalKept
	RemovalRemoved           = data.RemovalRemoved
	RemovalRemoving          = data.RemovalRemoving
	ScratchDelete            = data.ScratchDelete
	ScratchDeleting          = data.ScratchDeleting
	ScratchKeep              = data.ScratchKeep
	ScratchLeave             = data.ScratchLeave
	SourceDeleted            = data.SourceDeleted
	SourceDeleting           = data.SourceDeleting
	SourceKept               = data.SourceKept
)

var (
	ErrNotAbandonable      = data.ErrNotAbandonable
	ErrPackAbandoned       = data.ErrPackAbandoned
	ErrRawChanged          = data.ErrRawChanged
	ErrRawEvicting         = data.ErrRawEvicting
	ErrReleaseRefused      = data.ErrReleaseRefused
	ErrForgetRefused       = data.ErrForgetRefused
	ErrRemovalRefused      = data.ErrRemovalRefused
	ErrStreamPositions     = data.ErrStreamPositions
	ErrStreamReportRefused = data.ErrStreamReportRefused
)

func RunOfSnapshot(sourceID string) string { return data.RunOfSnapshot(sourceID) }
