package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"kairo/internal/store/dbtx"
)

const SourceRetention = 14 * 24 * time.Hour

const sourcePruneBatch = 100

const sourcePrunableSQL = `WITH starts(a,b) AS MATERIALIZED (SELECT e.source_snapshot_id,e.stream_snapshot_id FROM orchestration_tasks t
		CROSS JOIN LATERAL jsonb_each_text(COALESCE(t.execution_template_json::jsonb->'stream_starts','{}'::jsonb)) st(stream,input)
		CROSS JOIN LATERAL jsonb_array_elements(COALESCE(t.execution_template_json::jsonb->'inputs','[]'::jsonb)) i(input)
		JOIN orchestration_tasks r ON r.project_scope_id=t.project_scope_id AND r.name=i.input->>'task'
		JOIN orchestration_task_executions te ON te.task_scope_id=r.task_scope_id
		JOIN commands c ON c.execution_id=te.execution_id AND c.state='checkpointed'
		JOIN execution_requests e ON e.id=c.execution_id
		WHERE t.state IN('pending','running','blocked') AND i.input->>'name'=st.input AND (i.input->>'checkpoint'=c.id OR i.input->>'checkpoint'='latest'))
	SELECT s.id,COALESCE(s.project,''),s.pack_bytes FROM source_snapshots s
	WHERE s.pruned_at IS NULL AND COALESCE(s.sent_at,s.created_at)::timestamptz<$1::timestamptz
	AND NOT EXISTS(SELECT 1 FROM starts WHERE starts.a=s.id OR starts.b=s.id)
	AND NOT EXISTS(SELECT 1 FROM orchestration_tasks t WHERE t.source_snapshot_id=s.id AND t.state IN('pending','running','blocked'))
	AND NOT EXISTS(SELECT 1 FROM execution_requests e WHERE (e.source_snapshot_id=s.id OR e.stream_snapshot_id=s.id) AND e.state<>'terminal')
	AND NOT EXISTS(SELECT 1 FROM execution_requests e JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id
		WHERE (e.source_snapshot_id=s.id OR e.stream_snapshot_id=s.id) AND t.state IN('pending','running','blocked'))
	AND NOT EXISTS(SELECT 1 FROM data_objects d JOIN orchestration_tasks t ON t.task_scope_id=d.producer_task_scope_id
		WHERE t.source_snapshot_id=s.id AND d.dropped_at IS NULL)
	AND NOT EXISTS(SELECT 1 FROM orchestration_task_reruns r JOIN orchestration_tasks t ON t.task_scope_id=r.task_scope_id
		WHERE r.source_snapshot_id=s.id AND t.state IN('pending','running','blocked'))
	AND NOT EXISTS(SELECT 1 FROM project_sources p WHERE p.snapshot_id=s.id)
	AND NOT EXISTS(SELECT 1 FROM control_source_runs c JOIN execution_requests e ON e.id=c.execution_id WHERE c.source_id=s.id AND e.state<>'terminal')
	ORDER BY s.created_at,s.id LIMIT $2`

func (s *Store) TouchSourceSnapshot(ctx context.Context, id string) error {
	_, err := s.exec(ctx, `UPDATE source_snapshots SET sent_at=$1 WHERE id=$2 AND pruned_at IS NULL`, now(), id)
	return err
}

func snapshotGoneTx(ctx context.Context, q queryer, id string) (string, error) {
	var prunedAt sql.NullString
	err := q.QueryRowContext(ctx, `SELECT pruned_at FROM source_snapshots WHERE id=$1`, id).Scan(&prunedAt)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return fmt.Sprintf("source snapshot %s is not recorded (kairo source)", id), nil
	case err != nil:
		return "", err
	case prunedAt.Valid:
		return fmt.Sprintf("source snapshot %s was removed at %s, as nothing used it for %d days: send the code again (kairo project apply) and rerun with the snapshot it records", id, prunedAt.String, int(SourceRetention.Hours()/24)), nil
	}
	return "", nil
}

func (s *Store) PruneSourceSnapshots(ctx context.Context, before time.Time) ([]string, int64, error) {
	var pruned []string
	var freed int64
	if _, err := s.exec(ctx, `UPDATE source_snapshots SET list='' WHERE pruned_at IS NOT NULL AND list<>''`); err != nil {
		return nil, 0, err
	}
	for {
		ids, bytes, err := s.pruneSourceBatch(ctx, before)
		pruned, freed = append(pruned, ids...), freed+bytes
		if err != nil || len(ids) < sourcePruneBatch {
			return pruned, freed, err
		}
	}
}

func (s *Store) PrunedSources(ctx context.Context, ids []string) (map[string]bool, error) {
	pruned := map[string]bool{}
	if len(ids) == 0 {
		return pruned, nil
	}
	err := eachRow(ctx, s.db, `SELECT id FROM source_snapshots WHERE id=ANY($1::text[]) AND pruned_at IS NOT NULL`, []any{ids}, func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		pruned[id] = true
		return nil
	})
	return pruned, err
}

func (s *Store) pruneSourceBatch(ctx context.Context, before time.Time) ([]string, int64, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()
	type prunable struct {
		id, project string
		bytes       int64
	}
	var found []prunable
	err = eachRow(ctx, tx, sourcePrunableSQL, []any{before.UTC().Format(time.RFC3339Nano), sourcePruneBatch}, func(rows *sql.Rows) error {
		var p prunable
		if err := rows.Scan(&p.id, &p.project, &p.bytes); err != nil {
			return err
		}
		found = append(found, p)
		return nil
	})
	if err != nil || len(found) == 0 {
		return nil, 0, err
	}
	t := dbtx.Now()
	var ids []string
	var freed int64
	for _, p := range found {
		if _, err = tx.ExecContext(ctx, `UPDATE source_snapshots SET pruned_at=$1,list='' WHERE id=$2 AND pruned_at IS NULL`, t, p.id); err != nil {
			return nil, 0, err
		}
		if err = dbtx.AppendEvent(ctx, tx, "source_snapshot_pruned", nil, "source", p.id, nil, map[string]any{"project": p.project, "pack_bytes": p.bytes, "older_than": formatAbout(SourceRetention)}); err != nil {
			return nil, 0, err
		}
		ids, freed = append(ids, p.id), freed+p.bytes
	}
	return ids, freed, tx.Commit()
}
