package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type NodeRetirement struct {
	Released         int    `json:"released_leases"`
	AlreadyRetiredAt string `json:"already_retired_at,omitempty"`
}

func (s *Store) RetireNode(ctx context.Context, nodeID, actor, reason string) (NodeRetirement, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return NodeRetirement{}, err
	}
	defer tx.Rollback()
	var retiredAt sql.NullString
	if err = tx.QueryRowContext(ctx, `SELECT (SELECT created_at FROM coordination_events WHERE event_type='node_retired' AND aggregate_type='node' AND aggregate_id=n.id ORDER BY sequence DESC LIMIT 1)
		FROM nodes n WHERE n.id=$1 AND NOT n.enabled`, nodeID).Scan(&retiredAt); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return NodeRetirement{}, err
	}
	if retiredAt.Valid {
		released, err := settleRetiredNodeTx(ctx, tx, nodeID, now())
		if err != nil {
			return NodeRetirement{}, err
		}
		return NodeRetirement{Released: released, AlreadyRetiredAt: retiredAt.String}, tx.Commit()
	}
	if _, err := fenceNodeTx(ctx, tx, nodeID, actor, reason); err != nil {
		return NodeRetirement{}, err
	}
	t := now()
	released, err := settleRetiredNodeTx(ctx, tx, nodeID, t)
	if err != nil {
		return NodeRetirement{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE executors SET enabled=FALSE,updated_at=$1 WHERE node_id=$2`, t, nodeID); err != nil {
		return NodeRetirement{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE nodes SET enabled=FALSE,updated_at=$1 WHERE id=$2`, t, nodeID); err != nil {
		return NodeRetirement{}, fmt.Errorf("disable node %s: %w", nodeID, err)
	}
	if err = appendCoordinationEventTx(ctx, tx, "node_retired", nil, "node", nodeID, nil, map[string]any{"actor": actor, "reason": reason, "released_leases": released}); err != nil {
		return NodeRetirement{}, err
	}
	return NodeRetirement{Released: released}, tx.Commit()
}

func settleRetiredNodeTx(ctx context.Context, tx *sql.Tx, nodeID, t string) (int, error) {
	type stale struct {
		lease, executionID string
		attempt            sql.NullString
		epoch              int64
	}
	var leases []stale
	err := eachRow(ctx, tx, `SELECT l.id,l.attempt_id,l.coordination_epoch,l.execution_id FROM leases l JOIN executors x ON x.id=l.executor_id
		WHERE x.node_id=$1 AND l.state='stale' ORDER BY l.id`, []any{nodeID}, func(rows *sql.Rows) error {
		var x stale
		if err := rows.Scan(&x.lease, &x.attempt, &x.epoch, &x.executionID); err != nil {
			return err
		}
		leases = append(leases, x)
		return nil
	})
	if err != nil {
		return 0, err
	}
	for _, x := range leases {
		if x.attempt.Valid {
			if _, err = tx.ExecContext(ctx, `UPDATE attempt_processes SET exited_at=$1,last_seen_at=$2 WHERE attempt_id=$3 AND exited_at IS NULL`, t, t, x.attempt.String); err != nil {
				return 0, err
			}
		}
		if _, err = tx.ExecContext(ctx, `UPDATE leases SET state='released',released_at=$1 WHERE id=$2 AND state='stale'`, t, x.lease); err != nil {
			return 0, err
		}
		if x.attempt.Valid {
			if _, err = tx.ExecContext(ctx, `UPDATE attempts SET state='quiesced',quiesced_at=$1,exited_at=COALESCE(exited_at,$2) WHERE id=$3 AND state='lost'`, t, t, x.attempt.String); err != nil {
				return 0, err
			}
			if _, err = tx.ExecContext(ctx, `UPDATE pause_targets SET state='quiesced',blocker_reason=NULL,updated_at=$1 WHERE execution_id=$2 AND attempt_id=$3`, t, x.executionID, x.attempt.String); err != nil {
				return 0, err
			}
		}
		var projectID string
		if err = tx.QueryRowContext(ctx, `SELECT project_scope_id FROM execution_requests WHERE id=$1`, x.executionID).Scan(&projectID); err != nil {
			return 0, err
		}
		if err = appendCoordinationEventTx(ctx, tx, "stale_lease_reconciled", &projectID, "lease", x.lease, &x.epoch, map[string]string{"node_id": nodeID, "execution_id": x.executionID, "reason": "node retired"}); err != nil {
			return 0, err
		}
	}
	exited, err := settleExitedOnNodeTx(ctx, tx, nodeID, t)
	if err != nil {
		return 0, err
	}
	if err = clearReleasedLeaseSettingsTx(ctx, tx); err != nil {
		return 0, err
	}
	return len(leases) + exited, nil
}

func settleExitedOnNodeTx(ctx context.Context, tx *sql.Tx, nodeID, t string) (int, error) {
	type exited struct {
		lease, attempt, executionID string
		epoch                       int64
	}
	var found []exited
	err := eachRow(ctx, tx, `SELECT l.id,a.id,a.execution_id,l.coordination_epoch FROM leases l JOIN attempts a ON a.id=l.attempt_id JOIN executors x ON x.id=l.executor_id
		WHERE x.node_id=$1 AND l.state='releasing' AND a.state='exited' ORDER BY l.id`, []any{nodeID}, func(rows *sql.Rows) error {
		var x exited
		if err := rows.Scan(&x.lease, &x.attempt, &x.executionID, &x.epoch); err != nil {
			return err
		}
		found = append(found, x)
		return nil
	})
	if err != nil {
		return 0, err
	}
	for _, x := range found {
		if _, err = tx.ExecContext(ctx, `UPDATE attempt_processes SET exited_at=$1,last_seen_at=$1 WHERE attempt_id=$2 AND exited_at IS NULL`, t, x.attempt); err != nil {
			return 0, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE attempts SET state='quiesced',quiesced_at=$1 WHERE id=$2 AND state='exited'`, t, x.attempt); err != nil {
			return 0, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE leases SET state='released',released_at=$1 WHERE id=$2 AND state='releasing'`, t, x.lease); err != nil {
			return 0, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE pause_targets SET state='quiesced',updated_at=$1 WHERE execution_id=$2 AND attempt_id=$3`, t, x.executionID, x.attempt); err != nil {
			return 0, err
		}
		projectID, err := executionProjectIDTx(ctx, tx, x.executionID)
		if err != nil {
			return 0, err
		}
		if err = appendCoordinationEventTx(ctx, tx, "attempt_quiesced", &projectID, "attempt", x.attempt, &x.epoch, map[string]any{"execution_id": x.executionID, "lease_id": x.lease, "reason": "node " + nodeID + " retired"}); err != nil {
			return 0, err
		}
		if err = appendCoordinationEventTx(ctx, tx, "lease_released", &projectID, "lease", x.lease, &x.epoch, map[string]any{"execution_id": x.executionID, "attempt_id": x.attempt, "reason": "node " + nodeID + " retired"}); err != nil {
			return 0, err
		}
	}
	return len(found), nil
}
