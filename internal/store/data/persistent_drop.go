package data

import (
	"context"
	"database/sql"

	"kairo/internal/store/dbtx"
)

const supersededBatch = 50

func dropSupersededPersistentTx(ctx context.Context, tx *sql.Tx, executorID string) error {
	type superseded struct {
		objectID  string
		projectID sql.NullString
		packBytes int64
		listed    bool
		task      string
	}
	var found []superseded
	lock, err := dbtx.LockClause(ctx, tx, ` FOR UPDATE OF d SKIP LOCKED`)
	if err != nil {
		return err
	}
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.project_scope_id,COALESCE(d.pack_bytes,0),d.manifest IS NOT NULL,e.task_scope_id FROM data_objects d
		JOIN execution_requests e ON e.id=d.source_id
		WHERE d.executor_id=$1 AND d.kind='output' AND d.state='packed' AND d.lifecycle='durable' AND d.dropped_at IS NULL
		AND e.persistent AND NOT e.durable_outputs AND e.task_scope_id IS NOT NULL
		AND EXISTS(SELECT 1 FROM data_objects n JOIN execution_requests ne ON ne.id=n.source_id
			WHERE ne.task_scope_id=e.task_scope_id AND n.kind='output' AND n.state='packed' AND n.lifecycle='durable' AND n.dropped_at IS NULL
			AND (n.packed_at::timestamptz>d.packed_at::timestamptz OR n.packed_at=d.packed_at AND n.id>d.id))
		ORDER BY d.packed_at,d.id LIMIT $2`+lock, []any{executorID, supersededBatch}, func(rows *sql.Rows) error {
		var x superseded
		if err := rows.Scan(&x.objectID, &x.projectID, &x.packBytes, &x.listed, &x.task); err != nil {
			return err
		}
		found = append(found, x)
		return nil
	})
	if err != nil {
		return err
	}
	t := dbtx.Now()
	for _, x := range found {
		why, err := PinnedSourceTx(ctx, tx, x.objectID)
		if err != nil {
			return err
		}
		if why != "" {
			continue
		}
		var fetching, verified int
		if err := tx.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM object_placements WHERE object_id=$1 AND state='fetching'),
			(SELECT COUNT(*) FROM object_copies WHERE object_id=$1 AND state='verified' AND check_problem IS NULL)`, x.objectID).Scan(&fetching, &verified); err != nil {
			return err
		}
		if fetching > 0 || !x.listed && verified == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET lifecycle='temporal',dropped_at=$1,updated_at=$1 WHERE id=$2 AND dropped_at IS NULL`, t, x.objectID); err != nil {
			return err
		}
		var project *string
		if x.projectID.Valid {
			project = &x.projectID.String
		}
		if err := dbtx.AppendEvent(ctx, tx, "data_dropped", project, "object", x.objectID, nil, map[string]any{
			"actor": "kairo", "reason": "a persistent task's output a later one of the task supersedes", "pack_bytes": x.packBytes}); err != nil {
			return err
		}
	}
	return nil
}
