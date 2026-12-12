package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const PausedCancelAfter = 24 * time.Hour

const pausedCancelActor = "kairo (paused for a day)"

const pausedForADaySQL = ` FROM orchestration_tasks t
	JOIN coordination_scopes p ON p.id=t.project_scope_id JOIN coordination_scopes ts ON ts.id=t.task_scope_id
	JOIN LATERAL (SELECT MIN(g.updated_at::timestamptz) AS closed FROM admission_gates g
		WHERE g.state='closed' AND g.scope_id IN(t.project_scope_id,ts.parent_id,t.task_scope_id)) c ON c.closed IS NOT NULL
	WHERE p.kind='project' AND t.state IN('pending','running','blocked') AND GREATEST(c.closed,t.updated_at::timestamptz)<=$1::timestamptz
	AND NOT EXISTS(SELECT 1 FROM execution_requests e WHERE e.task_scope_id=t.task_scope_id AND e.state<>'terminal' AND (e.started_at IS NOT NULL OR e.state='started'))`

func (s *Store) CancelPausedTasks(ctx context.Context, now time.Time) ([]string, error) {
	before := instantString(now.Add(-PausedCancelAfter))
	var found [][2]string
	err := eachRow(ctx, s.db, `SELECT p.external_key,t.name`+pausedForADaySQL+` ORDER BY p.external_key,t.name`, []any{before}, func(rows *sql.Rows) error {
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
		done, err := s.cancelPausedTask(ctx, f[0], f[1], before)
		if err != nil {
			return cancelled, err
		}
		if done {
			cancelled = append(cancelled, f[0]+"/"+f[1])
		}
	}
	return cancelled, nil
}

func (s *Store) cancelPausedTask(ctx context.Context, project, name, before string) (bool, error) {
	_, err := s.cancelTask(ctx, project, name, pausedCancelActor, false, func(ctx context.Context, tx *sql.Tx) (bool, error) {
		var due bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1`+pausedForADaySQL+` AND p.external_key=$2 AND t.name=$3)`, before, project, name).Scan(&due)
		return due, err
	})
	var conflict taskConflict
	if errors.Is(err, errCancelNotDue) || errors.As(err, &conflict) {
		return false, nil
	}
	return err == nil, err
}
