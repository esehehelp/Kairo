package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"

	"kairo/internal/id"
	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const (
	LifecycleDurable  = "durable"
	LifecycleTemporal = "temporal"
)

const (
	ObjectOutput  = "output"
	ObjectScratch = "scratch"
)

type PackOrder struct {
	ObjectID       string `json:"object_id"`
	Kind           string `json:"kind"`
	SourceID       string `json:"source_id"`
	StoreID        string `json:"store_id"`
	Root           string `json:"root"`
	Path           string `json:"path"`
	Bytes          *int64 `json:"bytes,omitempty"`
	Identity       bool   `json:"identity,omitempty"`
	Transfer       bool   `json:"transfer,omitempty"`
	Drop           bool   `json:"drop,omitempty"`
	ManifestSHA256 string `json:"manifest_sha256,omitempty"`
	DropSource     bool   `json:"drop_source,omitempty"`
	Since          string `json:"since,omitempty"`
	Previous       string `json:"previous,omitempty"`
	LeaveFree      int64  `json:"leave_free,omitempty"`
	Superseded     bool   `json:"superseded,omitempty"`
}

type PackMade struct {
	ObjectID       string `json:"object_id"`
	ExecutorID     string `json:"executor_id"`
	PackPath       string `json:"pack_path"`
	ManifestPath   string `json:"manifest_path"`
	PackBytes      int64  `json:"pack_bytes"`
	ContentBytes   int64  `json:"content_bytes"`
	Files          int64  `json:"files"`
	Skipped        int64  `json:"skipped"`
	PackSHA256     string `json:"pack_sha256"`
	ManifestSHA256 string `json:"manifest_sha256"`
	Identity       bool   `json:"identity,omitempty"`
	Manifest       string `json:"manifest,omitempty"`
	Transfer       bool   `json:"transfer,omitempty"`
	Dropped        bool   `json:"dropped,omitempty"`
	SourceRemoved  bool   `json:"source_removed,omitempty"`
	File           bool   `json:"file,omitempty"`
	MarkerRestored bool   `json:"marker_restored,omitempty"`
	PresentListed  bool   `json:"present_listed,omitempty"`
}

const maxManifestBytes = 256 << 20

var rankRun = regexp.MustCompile(`^(.+)-rank[0-9]+$`)

func RunEndedTx(ctx context.Context, q dbtx.Queryer, runID string) (bool, error) {
	base := runID
	if m := rankRun.FindStringSubmatch(runID); m != nil {
		base = m[1]
	}
	var taskState sql.NullString
	var ordinal sql.NullInt64
	var executionState string
	err := q.QueryRowContext(ctx, `SELECT e.state,t.state,o.execution_ordinal FROM execution_requests e
		LEFT JOIN orchestration_task_executions o ON o.execution_id=e.id LEFT JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id
		WHERE e.id=$1`, base).Scan(&executionState, &taskState, &ordinal)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !ordinal.Valid {
		return executionState == "terminal", nil
	}
	if taskState.String != "pending" && taskState.String != "running" {
		return true, nil
	}
	var later bool
	err = q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM orchestration_task_executions o JOIN orchestration_task_executions b ON b.task_scope_id=o.task_scope_id
		WHERE b.execution_id=$1 AND o.execution_ordinal>b.execution_ordinal AND o.reason NOT IN('continuation','loss_continuation','failure_continuation'))`, base).Scan(&later)
	return later, err
}

func (s *Store) PacksToMake(ctx context.Context, executorID string) ([]PackOrder, error) {
	var out []PackOrder
	err := dbtx.ReadFirst(ctx, s.db, func(tx *sql.Tx) (err error) {
		out, err = s.packsToMakeTx(ctx, tx, executorID)
		return err
	})
	return out, err
}

func (s *Store) packsToMakeTx(ctx context.Context, tx *sql.Tx, executorID string) ([]PackOrder, error) {
	var err error
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	if err := moveStuckImportsTx(ctx, tx, executorID, declared); err != nil {
		return nil, err
	}
	type due struct {
		kind, sourceID, storeID, root, path, projectID string
	}
	var found []due
	err = dbtx.EachRow(ctx, tx, `SELECT o.run_id,o.store_id,o.root,o.path,x.node_id,e.project_scope_id
		FROM run_outputs o LEFT JOIN attempts a ON a.id=o.last_attempt_id JOIN execution_requests e ON e.id=COALESCE(a.execution_id,o.run_id) JOIN executors x ON x.id=o.executor_id
		WHERE o.executor_id=$1 AND o.state='active' AND (a.state='quiesced' OR o.last_attempt_id IS NULL)
		AND NOT EXISTS(SELECT 1 FROM data_objects d WHERE d.kind='output' AND d.source_id=o.run_id AND d.store_id=o.store_id)
		ORDER BY o.created_at,o.run_id`, []any{executorID}, func(rows *sql.Rows) error {
		var d due
		var nodeID string
		if err := rows.Scan(&d.sourceID, &d.storeID, &d.root, &d.path, &nodeID, &d.projectID); err != nil {
			return err
		}
		if OutputOwnership(declared, nodeID, d.storeID, d.root, d.path, d.sourceID) == "" {
			d.kind = ObjectOutput
			found = append(found, d)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, tx, `SELECT k.attempt_id,k.store_id,k.root,k.path,x.node_id,e.project_scope_id
		FROM attempt_scratch k JOIN attempts a ON a.id=k.attempt_id JOIN execution_requests e ON e.id=a.execution_id JOIN executors x ON x.id=k.executor_id
		WHERE k.executor_id=$1 AND k.state='kept' AND a.state='quiesced'
		AND NOT EXISTS(SELECT 1 FROM data_objects d WHERE d.kind='scratch' AND d.source_id=k.attempt_id AND d.store_id=k.store_id)
		ORDER BY k.settled_at,k.attempt_id`, []any{executorID}, func(rows *sql.Rows) error {
		var d due
		var nodeID string
		if err := rows.Scan(&d.sourceID, &d.storeID, &d.root, &d.path, &nodeID, &d.projectID); err != nil {
			return err
		}
		if scratchOwnership(declared, nodeID, d.storeID, d.root, d.path, d.sourceID) == "" {
			d.kind = ObjectScratch
			found = append(found, d)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	t := dbtx.Now()
	for _, d := range found {
		if d.kind == ObjectOutput {
			ended, err := RunEndedTx(ctx, tx, d.sourceID)
			if err != nil {
				return nil, err
			}
			if !ended {
				continue
			}
			removing, err := settleRemovalsBeforePackTx(ctx, tx, d.sourceID, d.storeID, d.projectID)
			if err != nil {
				return nil, err
			}
			if removing {
				continue
			}
		}
		lifecycle, producer := LifecycleDurable, any(nil)
		if d.kind == ObjectOutput {
			base := d.sourceID
			if m := rankRun.FindStringSubmatch(base); m != nil {
				base = m[1]
			}
			var regenerable, persistent, durable bool
			var taskScope sql.NullString
			if err = tx.QueryRowContext(ctx, `SELECT e.regenerable,o.task_scope_id,e.persistent,e.durable_outputs FROM execution_requests e LEFT JOIN orchestration_task_executions o ON o.execution_id=e.id WHERE e.id=$1`, base).
				Scan(&regenerable, &taskScope, &persistent, &durable); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
			switch {
			case regenerable && taskScope.Valid:
				lifecycle, producer = LifecycleTemporal, taskScope.String
			case persistent && !durable:
				lifecycle = LifecycleTemporal
			}
		}
		objectID := id.New("obj")
		if err := checkMade(recObject, "packing"); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,producer_task_scope_id,created_at,updated_at)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,'packing',$9,$10,$11,$12)`, objectID, d.kind, d.sourceID, d.storeID, executorID, d.root, d.path, d.projectID, lifecycle, producer, t, t); err != nil {
			return nil, err
		}
		if err = dbtx.AppendEvent(ctx, tx, "pack_ordered", &d.projectID, "object", objectID, nil, map[string]any{"kind": d.kind, "source_id": d.sourceID, "store_id": d.storeID, "path": d.path}); err != nil {
			return nil, err
		}
	}
	if err = dropEmptySnapshotsTx(ctx, tx, executorID); err != nil {
		return nil, err
	}
	if err = dropSupersededPersistentTx(ctx, tx, executorID); err != nil {
		return nil, err
	}
	if err = s.orderRunSnapshotsTx(ctx, tx, declared, executorID); err != nil {
		return nil, err
	}
	movingFrom := map[string]string{}
	for _, d := range declared {
		if d.MovedFrom != "" {
			movingFrom[d.ID] = machine.StoreRootKey(d.MovedFrom)
		}
	}
	out := []PackOrder{}
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.kind,d.source_id,d.store_id,d.root,d.source_path,x.node_id,
		CASE WHEN d.kind='output' THEN (SELECT o.bytes FROM run_outputs o WHERE o.run_id=d.source_id AND o.store_id=d.store_id)
		WHEN d.kind='output-move' THEN (SELECT o.bytes FROM run_outputs o WHERE o.run_id=split_part(d.source_id,'~',1) AND o.store_id=d.store_id)
		ELSE (SELECT k.bytes FROM attempt_scratch k WHERE k.attempt_id=d.source_id) END,d.lifecycle,COALESCE(d.snapshot_since,''),`+supersededSnapshot("d")+`,
		COALESCE((SELECT p.id FROM data_objects p WHERE d.kind='run-snapshot' AND p.kind='run-snapshot' AND p.store_id=d.store_id AND p.id<>d.id
			AND snapshot_run(p.source_id)=snapshot_run(d.source_id) AND p.created_at::timestamptz=d.snapshot_since::timestamptz ORDER BY p.id LIMIT 1),'')
		FROM data_objects d JOIN executors x ON x.id=d.executor_id WHERE d.executor_id=$1 AND d.state='packing' ORDER BY d.created_at,d.id`, []any{executorID}, func(rows *sql.Rows) error {
		var o PackOrder
		var nodeID, lifecycle string
		var bytes sql.NullInt64
		if err := rows.Scan(&o.ObjectID, &o.Kind, &o.SourceID, &o.StoreID, &o.Root, &o.Path, &nodeID, &bytes, &lifecycle, &o.Since, &o.Superseded, &o.Previous); err != nil {
			return err
		}
		o.Identity = lifecycle == LifecycleTemporal && o.Kind != ObjectOutputMove
		moving := (o.Kind == ObjectOutput || o.Kind == ObjectScratch) && movingFrom[o.StoreID] != "" && movingFrom[o.StoreID] == machine.StoreRootKey(o.Root)
		if !moving && sourceOwnership(declared, o.Kind, nodeID, o.StoreID, o.Root, o.Path, o.SourceID) != "" {
			return nil
		}
		if o.Kind == ObjectOutputMove {
			o.SourceID = runOfMove(o.SourceID)
		}
		if bytes.Valid {
			o.Bytes = &bytes.Int64
		}
		out = append(out, o)
		return nil
	})
	if err != nil {
		return nil, err
	}
	keepSource := map[string]bool{}
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.kind,d.source_id,d.store_id,d.root,d.source_path,x.node_id,d.content_bytes,d.transfer_state,d.manifest_sha256
		FROM data_objects d JOIN executors x ON x.id=d.executor_id
		WHERE d.executor_id=$1 AND d.lifecycle='temporal' AND d.state='packed' AND d.transfer_state IN('packing','dropping') ORDER BY d.updated_at,d.id`, []any{executorID}, func(rows *sql.Rows) error {
		var o PackOrder
		var nodeID, transfer string
		var bytes sql.NullInt64
		var listSHA sql.NullString
		if err := rows.Scan(&o.ObjectID, &o.Kind, &o.SourceID, &o.StoreID, &o.Root, &o.Path, &nodeID, &bytes, &transfer, &listSHA); err != nil {
			return err
		}
		o.Transfer, o.Drop, o.ManifestSHA256 = transfer == transferPacking, transfer == transferDropping, listSHA.String
		if o.Kind == ObjectOutputMove {
			if !o.Drop {
				return nil
			}
			o.SourceID = runOfMove(o.SourceID)
			if sourceOwnership(declared, o.Kind, nodeID, o.StoreID, o.Root, o.Path, o.SourceID) != "" {
				keepSource[o.ObjectID] = true
			}
		}
		moving := (o.Kind == ObjectOutput || o.Kind == ObjectScratch) && movingFrom[o.StoreID] != "" && movingFrom[o.StoreID] == machine.StoreRootKey(o.Root)
		if o.Transfer && !moving && sourceOwnership(declared, o.Kind, nodeID, o.StoreID, o.Root, o.Path, o.SourceID) != "" {
			return nil
		}
		if bytes.Valid {
			o.Bytes = &bytes.Int64
		}
		out = append(out, o)
		return nil
	})
	if err != nil {
		return nil, err
	}
	for i := range out {
		if out[i].Drop && out[i].Kind == ObjectOutputMove && !keepSource[out[i].ObjectID] {
			if out[i].DropSource, err = moveDropsSourceTx(ctx, tx, out[i].ObjectID); err != nil {
				return nil, err
			}
		}
	}
	byID := map[string]machine.Store{}
	for _, d := range declared {
		byID[d.ID] = d
	}
	for i := range out {
		d, ok := byID[out[i].StoreID]
		if !ok {
			continue
		}
		out[i].LeaveFree = PackLeaveFree(d)
	}
	return out, nil
}

func (s *Store) RecordPack(ctx context.Context, made PackMade) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var executorID, root, state, kind, sourceID, lifecycle string
	var projectID sql.NullString
	var packSHA, listSHA sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT executor_id,root,state,kind,source_id,project_scope_id,pack_sha256,lifecycle,manifest_sha256 FROM data_objects WHERE id=$1 FOR UPDATE`, made.ObjectID).
		Scan(&executorID, &root, &state, &kind, &sourceID, &projectID, &packSHA, &lifecycle, &listSHA)
	if errors.Is(err, sql.ErrNoRows) {
		return dbtx.ErrNotFound
	}
	if err != nil {
		return err
	}
	if executorID != made.ExecutorID {
		return fmt.Errorf("object %s is executor %s's to pack, not %s's", made.ObjectID, executorID, made.ExecutorID)
	}
	if state == "abandoned" && kind == ObjectRunSnapshot {
		return fmt.Errorf("%w: run snapshot %s was abandoned once its run's output was packed, and its files removed", ErrPackAbandoned, made.ObjectID)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET pack_problem=NULL,pack_problem_at=NULL WHERE id=$1 AND pack_problem IS NOT NULL`, made.ObjectID); err != nil {
		return err
	}
	if made.MarkerRestored && state != "packed" {
		attempt := sourceID
		if kind == ObjectOutput {
			var last sql.NullString
			if err = tx.QueryRowContext(ctx, `SELECT last_attempt_id FROM run_outputs WHERE run_id=$1 ORDER BY updated_at DESC LIMIT 1`, sourceID).Scan(&last); err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			attempt = last.String
		}
		var project *string
		if projectID.Valid {
			project = &projectID.String
		}
		if err = dbtx.AppendEvent(ctx, tx, "marker_restored", project, "object", made.ObjectID, nil, map[string]any{
			"kind": kind, "source_id": sourceID, "attempt_id": attempt, "reason": "the directory's marker was gone when it was packed (the work removed it); written back"}); err != nil {
			return err
		}
	}
	if made.Transfer || made.Dropped {
		return recordTransferTx(ctx, tx, made, root, projectID)
	}
	if made.File && kind == ObjectImport {
		if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET source_file=true WHERE id=$1`, made.ObjectID); err != nil {
			return err
		}
	}
	if made.Identity != (lifecycle == LifecycleTemporal && kind != ObjectOutputMove) {
		return fmt.Errorf("object %s is %s: an identity is recorded for a temporal object, a pack for a durable one or a move", made.ObjectID, lifecycle)
	}
	if made.Identity {
		return recordIdentityTx(ctx, tx, made, root, state, kind, sourceID, projectID, listSHA)
	}
	if state == "packed" {
		if packSHA.String == made.PackSHA256 {
			return tx.Commit()
		}
		return fmt.Errorf("object %s is already packed (sha256 %s)", made.ObjectID, packSHA.String)
	}
	switch {
	case !machine.IsPackPath(made.PackPath, root, made.ObjectID, ""):
		return fmt.Errorf("pack %s of object %s is not <root>/packs/<object id>.tar.zst under %s", made.PackPath, made.ObjectID, root)
	case !machine.IsPackPath(made.ManifestPath, root, made.ObjectID, ".files.tsv"):
		return fmt.Errorf("file list %s of object %s is not beside its pack", made.ManifestPath, made.ObjectID)
	case !sha256Hex.MatchString(made.PackSHA256) || !sha256Hex.MatchString(made.ManifestSHA256):
		return fmt.Errorf("pack of object %s: a sha256 is not 64 hex digits", made.ObjectID)
	case made.PackBytes <= 0 || made.ContentBytes < 0 || made.Files < 0 || made.Skipped < 0:
		return fmt.Errorf("pack of object %s: impossible sizes", made.ObjectID)
	}
	t := dbtx.Now()
	if err := checkTransition(recObject, state, "packed"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET state='packed',pack_path=$1,manifest_path=$2,content_bytes=$3,files=$4,skipped=$5,pack_bytes=$6,pack_sha256=$7,manifest_sha256=$8,packed_at=$9,updated_at=$10,present_listed=$12 WHERE id=$11`,
		made.PackPath, made.ManifestPath, made.ContentBytes, made.Files, made.Skipped, made.PackBytes, made.PackSHA256, made.ManifestSHA256, t, t, made.ObjectID, made.PresentListed); err != nil {
		return err
	}
	var project *string
	if projectID.Valid {
		project = &projectID.String
	}
	if err = dbtx.AppendEvent(ctx, tx, "packed", project, "object", made.ObjectID, nil, map[string]any{"kind": kind, "source_id": sourceID,
		"pack_bytes": made.PackBytes, "content_bytes": made.ContentBytes, "files": made.Files, "skipped": made.Skipped, "pack_sha256": made.PackSHA256}); err != nil {
		return err
	}
	if kind == ObjectOutputMove {
		if err = movePackedTx(ctx, tx, made.ObjectID, project); err != nil {
			return err
		}
	}
	return tx.Commit()
}

var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (s *Store) RecordPackProblem(ctx context.Context, executorID, objectID, problem string) error {
	if len(problem) > 1000 {
		problem = problem[:1000]
	}
	_, err := s.exec(ctx, `UPDATE data_objects SET pack_problem=NULLIF($1,''),pack_problem_at=CASE WHEN $1='' THEN NULL ELSE $2 END WHERE id=$3 AND executor_id=$4`,
		problem, dbtx.Now(), objectID, executorID)
	return err
}

func packProblemTx(ctx context.Context, q dbtx.Queryer, objectID string) (string, error) {
	var problem sql.NullString
	err := q.QueryRowContext(ctx, `SELECT pack_problem FROM data_objects WHERE id=$1`, objectID).Scan(&problem)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return problem.String, err
}
