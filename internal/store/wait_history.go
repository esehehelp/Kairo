package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type WaitTime struct {
	Project    string  `json:"project"`
	Queue      string  `json:"queue"`
	Node       string  `json:"node,omitempty"`
	Reason     string  `json:"reason"`
	Seconds    float64 `json:"seconds"`
	Executions int     `json:"executions"`
}

func (s *Store) WaitTimes(ctx context.Context, since, until time.Time) ([]WaitTime, error) {
	if !until.After(since) {
		return nil, errors.New("the end of the span is to be after its start")
	}
	out := []WaitTime{}
	err := eachRow(ctx, s.db, `SELECT p.external_key,COALESCE(q.external_key,''),COALESCE(h.node_id,''),h.reason_code,
		SUM(EXTRACT(EPOCH FROM LEAST(COALESCE(h.ended_at,$2),$2)-GREATEST(h.started_at,$1)))::float8,COUNT(DISTINCT h.execution_id)
		FROM admission_wait_history h JOIN execution_requests e ON e.id=h.execution_id
		JOIN coordination_scopes p ON p.id=e.project_scope_id LEFT JOIN coordination_scopes q ON q.id=e.queue_scope_id
		WHERE h.started_at<$2 AND COALESCE(h.ended_at,$2)>$1
		GROUP BY 1,2,3,4 ORDER BY 5 DESC,1,2,3,4`, []any{since.UTC(), until.UTC()}, func(rows *sql.Rows) error {
		var w WaitTime
		if err := rows.Scan(&w.Project, &w.Queue, &w.Node, &w.Reason, &w.Seconds, &w.Executions); err != nil {
			return err
		}
		out = append(out, w)
		return nil
	})
	return out, err
}

func (s *Store) PruneHistory(ctx context.Context, olderThan time.Duration) (int, error) {
	removed, err := s.hardwareStore.PruneHistory(ctx, olderThan)
	if err != nil {
		return removed, err
	}
	cutoff := time.Now().UTC().Add(-olderThan)
	for {
		result, err := s.execUnlocked(ctx, `DELETE FROM admission_wait_history WHERE id IN(SELECT id FROM admission_wait_history WHERE ended_at<$1 LIMIT $2)`, cutoff, pruneBatch)
		if err != nil {
			return removed, err
		}
		n, _ := result.RowsAffected()
		removed += int(n)
		if n < pruneBatch {
			return removed, nil
		}
	}
}
