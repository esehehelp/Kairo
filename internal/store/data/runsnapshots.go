package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"kairo/internal/id"
	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const ObjectRunSnapshot = "run-snapshot"

func RunOfSnapshot(sourceID string) string {
	if i := strings.LastIndex(sourceID, "~"); i > 0 {
		return sourceID[:i]
	}
	return sourceID
}

func supersededSnapshot(d string) string {
	return `(` + d + `.kind='run-snapshot' AND ` + d + `.checkpoint_command_id IS NULL AND EXISTS(SELECT 1 FROM data_objects n WHERE n.kind='output' AND n.state IN('packing','packed') AND n.source_id=snapshot_run(` + d + `.source_id) AND n.store_id=` + d + `.store_id))`
}

func (s *Store) orderRunSnapshotsTx(ctx context.Context, tx *sql.Tx, declared []machine.Store, executorID string) error {
	every := s.policy.RunSnapshotInterval
	if every <= 0 {
		return nil
	}
	cutoff := time.Now().UTC().Add(-every)
	type running struct {
		runID, storeID, root, path, nodeID, projectID, created, attemptID string
		last                                                              sql.NullString
		count                                                             int
		busy, regenerable                                                 bool
	}
	var runs []running
	err := dbtx.EachRow(ctx, tx, `SELECT o.run_id,o.store_id,o.root,o.path,x.node_id,e.project_scope_id,o.created_at,a.id,
		(SELECT d.created_at FROM data_objects d WHERE d.kind='run-snapshot' AND d.store_id=o.store_id AND snapshot_run(d.source_id)=o.run_id ORDER BY d.created_at::timestamptz DESC LIMIT 1),
		(SELECT COUNT(*) FROM data_objects d WHERE d.kind='run-snapshot' AND d.store_id=o.store_id AND snapshot_run(d.source_id)=o.run_id),
		EXISTS(SELECT 1 FROM data_objects d WHERE d.kind='run-snapshot' AND d.store_id=o.store_id AND snapshot_run(d.source_id)=o.run_id AND d.state='packing'),
		e.regenerable AND EXISTS(SELECT 1 FROM orchestration_task_executions t WHERE t.execution_id=e.id)
		FROM run_outputs o JOIN attempts a ON a.id=o.last_attempt_id JOIN execution_requests e ON e.id=a.execution_id JOIN executors x ON x.id=o.executor_id
		WHERE o.executor_id=$1 AND o.state='active' AND (NOT e.persistent OR e.durable_outputs)
		AND NOT EXISTS(SELECT 1 FROM data_objects d WHERE d.kind='output' AND d.source_id=o.run_id AND d.store_id=o.store_id)
		ORDER BY o.created_at,o.run_id`, []any{executorID}, func(rows *sql.Rows) error {
		var r running
		if err := rows.Scan(&r.runID, &r.storeID, &r.root, &r.path, &r.nodeID, &r.projectID, &r.created, &r.attemptID, &r.last, &r.count, &r.busy, &r.regenerable); err != nil {
			return err
		}
		runs = append(runs, r)
		return nil
	})
	if err != nil {
		return err
	}
	t := dbtx.Now()
	for _, r := range runs {
		if r.busy {
			continue
		}
		ended, err := RunEndedTx(ctx, tx, r.runID)
		if err != nil {
			return err
		}
		if ended || OutputOwnership(declared, r.nodeID, r.storeID, r.root, r.path, r.runID) != "" {
			continue
		}
		since := r.created
		if r.last.Valid {
			since = r.last.String
		}
		sinceTime, err := time.Parse(time.RFC3339Nano, since)
		if err != nil {
			return err
		}
		var state string
		if err = tx.QueryRowContext(ctx, `SELECT state FROM attempts WHERE id=$1`, r.attemptID).Scan(&state); err != nil {
			return err
		}
		var checkpoint sql.NullString
		err = tx.QueryRowContext(ctx, `SELECT c.id FROM commands c WHERE c.attempt_id=$1 AND c.state='checkpointed' AND c.updated_at::timestamptz>$2::text::timestamptz
			ORDER BY c.updated_at::timestamptz DESC,c.id DESC LIMIT 1`, r.attemptID, since).Scan(&checkpoint)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		checkpointed := checkpoint.Valid
		periodic := !r.regenerable && (state == "running" || state == "quiescing") && sinceTime.Before(cutoff)
		if !periodic && !checkpointed {
			continue
		}
		objectID := id.New("obj")
		sourceID := fmt.Sprintf("%s~%d", r.runID, r.count+1)
		var sinceAt any
		if r.last.Valid {
			sinceAt = r.last.String
		}
		if err := checkMade(recObject, "packing"); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,snapshot_since,name,created_at,updated_at,checkpoint_command_id)
			VALUES($1,'run-snapshot',$2,$3,$4,$5,$6,$7,'packing','durable',$8,$9,$10,$11,$12) ON CONFLICT DO NOTHING`,
			objectID, sourceID, r.storeID, executorID, r.root, r.path, r.projectID, sinceAt, "run-snapshots/"+sourceID, t, t, checkpoint); err != nil {
			return err
		}
		reason := "periodic"
		if checkpointed {
			reason = "checkpoint"
		}
		if err = dbtx.AppendEvent(ctx, tx, "pack_ordered", &r.projectID, "object", objectID, nil, map[string]any{"kind": ObjectRunSnapshot, "source_id": sourceID, "store_id": r.storeID, "path": r.path, "since": sinceAt, "reason": reason}); err != nil {
			return err
		}
	}
	return nil
}
