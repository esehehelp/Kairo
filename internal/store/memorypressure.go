package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const OriginMemoryPressure = "memory_pressure"

const memoryPressureAfter = 30 * time.Second

const memoryPressureSettled = time.Hour

func (s *Store) ReconcileMemoryPressure(ctx context.Context) (int, error) {
	t := time.Now().UTC()
	type pressed struct {
		node, observed string
		free, floor    int64
		since          time.Time
	}
	var nodes []pressed
	err := eachRow(ctx, s.db, `SELECT ri.node_id,o.observed_at,o.free_bytes,o.evidence_json FROM resource_instances ri
		JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=ri.id ORDER BY id DESC LIMIT 1)
		WHERE ri.kind='ram' AND ri.admin_state='enabled' AND o.valid_until::timestamptz>$1::timestamptz AND strpos(o.evidence_json,'under_floor_since')>0
		ORDER BY ri.node_id`, []any{t.Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
		var node, observed, evidence string
		var free sql.NullInt64
		if err := rows.Scan(&node, &observed, &free, &evidence); err != nil {
			return err
		}
		var e struct {
			Floor int64  `json:"floor_bytes"`
			Since string `json:"under_floor_since"`
		}
		if json.Unmarshal([]byte(evidence), &e) != nil {
			return nil
		}
		since, err := time.Parse(time.RFC3339Nano, e.Since)
		if err != nil || t.Sub(since) < memoryPressureAfter {
			return nil
		}
		nodes = append(nodes, pressed{node: node, observed: observed, free: free.Int64, floor: e.Floor, since: since})
		return nil
	})
	if err != nil {
		return 0, err
	}
	asked := 0
	var errs []error
	for _, n := range nodes {
		var unsettled bool
		if err := s.db.QueryRowContext(ctx, `SELECT `+givingWayOn,
			OriginMemoryPressure, n.node, t.Add(-memoryPressureSettled).Format(time.RFC3339Nano), n.observed).Scan(&unsettled); err != nil {
			errs = append(errs, fmt.Errorf("node %s: %w", n.node, err))
			continue
		}
		if unsettled {
			continue
		}
		var attemptID string
		var held int64
		err := s.db.QueryRowContext(ctx, `SELECT a.id,COALESCE(u.ram_held_bytes,u.ram_bytes,li.quantity) FROM lease_items li JOIN leases l ON l.id=li.lease_id JOIN attempts a ON a.id=l.attempt_id
			JOIN execution_requests e ON e.id=a.execution_id JOIN executors x ON x.id=l.executor_id LEFT JOIN attempt_usage u ON u.attempt_id=a.id
			WHERE x.node_id=$1 AND li.kind='ram' AND `+yieldableAttempt+`
			ORDER BY e.persistent DESC,COALESCE(u.ram_held_bytes,u.ram_bytes,li.quantity) DESC,a.id LIMIT 1`, n.node).Scan(&attemptID, &held)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("node %s: %w", n.node, err))
			continue
		}
		reason := fmt.Sprintf("node %s has had less RAM available than the %s kept free since %s (%s now); this attempt holds %s",
			n.node, formatBytes(n.floor), n.since.Local().Format("15:04:05"), formatBytes(n.free), formatBytes(held))
		if err := s.giveWay(ctx, attemptID, OriginMemoryPressure, reason); err != nil {
			if errors.Is(err, ErrNotFound) {
				continue
			}
			errs = append(errs, fmt.Errorf("suspend %s: %w", attemptID, err))
			continue
		}
		asked++
	}
	return asked, errors.Join(errs...)
}
