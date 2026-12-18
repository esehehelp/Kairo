package data

import (
	"context"
	"database/sql"
	"sort"
	"strconv"

	"kairo/internal/store/dbtx"
)

const (
	DefaultCASThresholdBytes int64 = 64 << 20

	LaneComputeBacked   = "compute-backed"
	LaneCheckpointChain = "checkpoint-chain"
	LaneDurableRetained = "durable-retained"

	StorageFormatInlineTar = "inline-tar"
	StorageFormatCASBlob   = "cas-blob"

	ActionEvictByValue             = "evict-by-value"
	ActionReclaimTemporalSnapshot  = "reclaim-temporal-snapshot"
	ActionReclaimCompletedSnapshot = "reclaim-completed-snapshot"
	ActionKeepActiveSnapshot       = "keep-active-snapshot"
	ActionCompactCAS               = "compact-cas"
	ActionKeepInline               = "keep-inline"
)

type DataRoutesFilter struct {
	Store   string
	Project string
	Lane    string
	Limit   int
}

type RouteLaneSummary struct {
	Lane             string `json:"lane"`
	Objects          int    `json:"objects"`
	Bytes            int64  `json:"bytes"`
	ReclaimableBytes int64  `json:"reclaimable_bytes"`
	CASObjects       int    `json:"cas_objects"`
	CASBytes         int64  `json:"cas_bytes"`
}

type DataRouteEntry struct {
	ObjectID      string `json:"object_id"`
	Kind          string `json:"kind"`
	Lifecycle     string `json:"lifecycle"`
	Project       string `json:"project,omitempty"`
	Task          string `json:"task,omitempty"`
	Name          string `json:"name,omitempty"`
	StoreID       string `json:"store_id,omitempty"`
	Bytes         int64  `json:"bytes"`
	ContentBytes  int64  `json:"content_bytes"`
	Copies        int    `json:"copies"`
	Lane          string `json:"lane"`
	StorageFormat string `json:"storage_format"`
	Action        string `json:"action"`
	Reason        string `json:"reason"`
	Reclaimable   bool   `json:"reclaimable,omitempty"`
}

type DataRoutesResult struct {
	CASThresholdBytes              int64              `json:"cas_threshold_bytes"`
	ReleaseCheckpointWallsOnOutput bool               `json:"release_checkpoint_walls_on_output"`
	Summary                        []RouteLaneSummary `json:"summary"`
	Objects                        []DataRouteEntry   `json:"objects"`
}

type RouteInput struct {
	ObjectID            string
	Kind                string
	Lifecycle           string
	Project             string
	Task                string
	Name                string
	StoreID             string
	PackBytes           int64
	ContentBytes        int64
	Copies              int
	HasProducer         bool
	Reproducible        bool
	HasDurableOutput    bool
	HasTemporalOutput   bool
	TaskState           string
	BehindWall          bool
	SupersededExecution bool
}

func RouteObject(in RouteInput, casThreshold int64, releaseWalls bool) DataRouteEntry {
	bytes := in.PackBytes
	if bytes <= 0 || in.Copies == 0 {
		bytes = in.ContentBytes
	}
	e := DataRouteEntry{
		ObjectID:     in.ObjectID,
		Kind:         in.Kind,
		Lifecycle:    in.Lifecycle,
		Project:      in.Project,
		Task:         in.Task,
		Name:         in.Name,
		StoreID:      in.StoreID,
		Bytes:        bytes,
		ContentBytes: in.ContentBytes,
		Copies:       in.Copies,
	}

	if in.Lifecycle == LifecycleTemporal && in.Copies == 0 {
		e.Lane = LaneComputeBacked
		e.StorageFormat = StorageFormatInlineTar
		e.Action = ActionEvictByValue
		if in.HasProducer && in.Reproducible {
			e.Reason = "temporal regenerable object evaluated by state-dependent V(o|S)"
		} else {
			e.Reason = "volatile-only object managed on volatile store"
		}
		return e
	}

	layer2Format := StorageFormatInlineTar
	layer2Action := ActionKeepInline
	if casThreshold > 0 && (in.ContentBytes >= casThreshold || in.PackBytes >= casThreshold) {
		layer2Format = StorageFormatCASBlob
		layer2Action = ActionCompactCAS
	}

	if in.Kind == ObjectRunSnapshot {
		e.Lane = LaneCheckpointChain
		e.StorageFormat = layer2Format
		switch {
		case in.HasTemporalOutput && !in.BehindWall:
			e.Action = ActionReclaimTemporalSnapshot
			e.Reclaimable = true
			e.Reason = "run finished with temporal output; durable snapshot can be reclaimed"
		case in.HasDurableOutput && (!in.BehindWall || (releaseWalls && in.TaskState == "succeeded")):
			e.Action = ActionReclaimCompletedSnapshot
			e.Reclaimable = true
			if in.BehindWall {
				e.Reason = "task succeeded with copied durable output; checkpoint wall releasable"
			} else {
				e.Reason = "run output already copied to durable store"
			}
		case in.HasDurableOutput && in.BehindWall:
			e.Action = ActionKeepActiveSnapshot
			if in.TaskState == "succeeded" {
				e.Reason = "held by kept checkpoint wall after task succeeded (enable release_checkpoint_walls_on_output to reclaim)"
			} else {
				e.Reason = "held by kept checkpoint wall on non-succeeded task"
			}
		default:
			e.Action = ActionKeepActiveSnapshot
			e.Reason = "active or unfinalized run snapshot"
		}
		return e
	}

	if in.Kind == ObjectOutput && in.SupersededExecution {
		e.Lane = LaneCheckpointChain
		e.StorageFormat = layer2Format
		e.Action = layer2Action
		if layer2Format == StorageFormatCASBlob {
			e.Reason = "older execution output of a continued/rerun task; deduplicate large files via CAS"
		} else {
			e.Reason = "older execution output of a continued/rerun task"
		}
		return e
	}

	e.Lane = LaneDurableRetained
	e.StorageFormat = layer2Format
	e.Action = layer2Action
	switch {
	case in.Kind == ObjectImport && layer2Format == StorageFormatCASBlob:
		e.Reason = "external import without compute recipe; route large files through CAS"
	case in.Kind == ObjectImport:
		e.Reason = "external import without compute recipe; keep inline"
	case layer2Format == StorageFormatCASBlob:
		e.Reason = "durable output; route large files (>= threshold) through CAS and skip compressed re-encoding"
	default:
		e.Reason = "durable object below CAS threshold; keep inline"
	}
	return e
}

func (s *Store) DataRoutes(ctx context.Context, filter DataRoutesFilter) (DataRoutesResult, error) {
	policy := s.dataPolicy()
	threshold := policy.CASThresholdBytes
	if threshold == 0 {
		threshold = DefaultCASThresholdBytes
	}
	if threshold < 0 {
		threshold = 0
	}
	res := DataRoutesResult{
		CASThresholdBytes:              threshold,
		ReleaseCheckpointWallsOnOutput: policy.ReleaseCheckpointWallsOnOutput,
		Summary:                        []RouteLaneSummary{},
		Objects:                        []DataRouteEntry{},
	}

	tx, err := s.beginRead(ctx)
	if err != nil {
		return res, err
	}
	defer tx.Rollback()

	query := `SELECT d.id,d.kind,d.lifecycle,COALESCE(p.external_key,''),COALESCE(t.name,''),COALESCE(d.name,''),
		COALESCE((SELECT c.store_id FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL ORDER BY c.store_id LIMIT 1),d.store_id),
		COALESCE(d.pack_bytes,0),COALESCE(d.content_bytes,0),
		(SELECT COUNT(*) FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL),
		d.producer_task_scope_id IS NOT NULL,
		d.regeneration_problem IS NULL,
		CASE WHEN d.kind='run-snapshot' THEN EXISTS(SELECT 1 FROM data_objects o JOIN object_copies co ON co.object_id=o.id AND co.state='verified' AND co.check_problem IS NULL
			WHERE o.kind='output' AND o.source_id=snapshot_run(d.source_id) AND o.state='packed' AND o.lifecycle='durable' AND o.dropped_at IS NULL) ELSE false END,
		CASE WHEN d.kind='run-snapshot' THEN EXISTS(SELECT 1 FROM data_objects o
			WHERE o.kind='output' AND o.source_id=snapshot_run(d.source_id) AND o.state='packed' AND o.lifecycle='temporal' AND o.dropped_at IS NULL) ELSE false END,
		COALESCE(t.state,''),
		CASE WHEN d.kind='run-snapshot' THEN ` + snapshotWall("snapshot_run(d.source_id)", "snapshot_seq(d.source_id)") + ` IS NOT NULL ELSE false END,
		CASE WHEN d.kind='output' AND ote.task_scope_id IS NOT NULL THEN EXISTS(SELECT 1 FROM orchestration_task_executions later JOIN data_objects lo ON lo.kind='output' AND lo.source_id=later.execution_id AND lo.state='packed' AND lo.dropped_at IS NULL
			WHERE later.task_scope_id=ote.task_scope_id AND later.execution_ordinal>ote.execution_ordinal) ELSE false END
		FROM data_objects d
		LEFT JOIN coordination_scopes p ON p.id=d.project_scope_id
		LEFT JOIN orchestration_task_executions ote ON (d.kind='output' AND ote.execution_id=d.source_id) OR (d.kind='run-snapshot' AND ote.execution_id=snapshot_run(d.source_id))
		LEFT JOIN orchestration_tasks t ON t.task_scope_id=COALESCE(ote.task_scope_id,d.producer_task_scope_id)
		WHERE d.state='packed' AND d.dropped_at IS NULL AND d.kind<>'output-move'
		AND (EXISTS(SELECT 1 FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL)
			OR d.lifecycle='temporal' AND d.source_state='present')`
	var args []any
	if filter.Project != "" {
		args = append(args, filter.Project)
		query += ` AND p.external_key=$` + strconv.Itoa(len(args))
	}
	if filter.Store != "" {
		args = append(args, filter.Store)
		n := strconv.Itoa(len(args))
		query += ` AND (d.store_id=$` + n + ` OR EXISTS(SELECT 1 FROM object_copies c WHERE c.object_id=d.id AND c.store_id=$` + n + ` AND c.state='verified' AND c.check_problem IS NULL))`
	}
	query += ` ORDER BY COALESCE(d.pack_bytes,d.content_bytes,0) DESC,d.id`

	summaryByLane := map[string]*RouteLaneSummary{
		LaneComputeBacked:   {Lane: LaneComputeBacked},
		LaneCheckpointChain: {Lane: LaneCheckpointChain},
		LaneDurableRetained: {Lane: LaneDurableRetained},
	}

	err = dbtx.EachRow(ctx, tx, query, args, func(rows *sql.Rows) error {
		var in RouteInput
		if err := rows.Scan(&in.ObjectID, &in.Kind, &in.Lifecycle, &in.Project, &in.Task, &in.Name, &in.StoreID,
			&in.PackBytes, &in.ContentBytes, &in.Copies, &in.HasProducer, &in.Reproducible,
			&in.HasDurableOutput, &in.HasTemporalOutput, &in.TaskState, &in.BehindWall, &in.SupersededExecution); err != nil {
			return err
		}
		entry := RouteObject(in, threshold, policy.ReleaseCheckpointWallsOnOutput)
		if filter.Lane != "" && entry.Lane != filter.Lane {
			return nil
		}
		sum := summaryByLane[entry.Lane]
		sum.Objects++
		sum.Bytes += entry.Bytes
		if entry.Reclaimable {
			sum.ReclaimableBytes += entry.Bytes
		}
		if entry.StorageFormat == StorageFormatCASBlob {
			sum.CASObjects++
			sum.CASBytes += entry.Bytes
		}
		if filter.Limit <= 0 || len(res.Objects) < filter.Limit {
			res.Objects = append(res.Objects, entry)
		}
		return nil
	})
	if err != nil {
		return res, err
	}

	for _, lane := range []string{LaneComputeBacked, LaneCheckpointChain, LaneDurableRetained} {
		sum := summaryByLane[lane]
		if sum.Objects > 0 {
			res.Summary = append(res.Summary, *sum)
		}
	}
	sort.SliceStable(res.Objects, func(i, j int) bool {
		if res.Objects[i].Bytes != res.Objects[j].Bytes {
			return res.Objects[i].Bytes > res.Objects[j].Bytes
		}
		return res.Objects[i].ObjectID < res.Objects[j].ObjectID
	})
	return res, nil
}
