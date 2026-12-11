package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const PausedCancelAfter = 24 * time.Hour

const pausedCancelActor = "kairo (paused for a day)"

func (s *Store) CancelPausedTasks(ctx context.Context, now time.Time) ([]string, error) {
	var found [][2]string
	err := eachRow(ctx, s.db, `SELECT p.external_key,t.name FROM orchestration_tasks t
		JOIN coordination_scopes p ON p.id=t.project_scope_id JOIN coordination_scopes ts ON ts.id=t.task_scope_id
		JOIN LATERAL (SELECT MIN(g.updated_at::timestamptz) AS closed FROM admission_gates g
			WHERE g.state='closed' AND g.scope_id IN(t.project_scope_id,ts.parent_id,t.task_scope_id)) c ON c.closed IS NOT NULL
		WHERE p.kind='project' AND t.state IN('pending','running','blocked') AND GREATEST(c.closed,t.updated_at::timestamptz)<=$1::timestamptz
		AND NOT EXISTS(SELECT 1 FROM execution_requests e WHERE e.task_scope_id=t.task_scope_id AND e.state<>'terminal' AND (e.started_at IS NOT NULL OR e.state='started'))
		ORDER BY p.external_key,t.name`, []any{instantString(now.Add(-PausedCancelAfter))}, func(rows *sql.Rows) error {
		var f [2]string
		if err := rows.Scan(&f[0], &f[1]); err != nil {
			return err
		}
		found = append(found, f)
		return nil
	})
	if err != nil {
		return nil, err
	}
	var cancelled []string
	for _, f := range found {
		if _, err := s.CancelTask(ctx, f[0], f[1], pausedCancelActor, false); err != nil {
			var conflict taskConflict
			if errors.As(err, &conflict) {
				continue
			}
			return cancelled, err
		}
		cancelled = append(cancelled, f[0]+"/"+f[1])
	}
	return cancelled, nil
}
