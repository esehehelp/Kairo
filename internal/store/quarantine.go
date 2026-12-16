package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

const AllNodes = "*"

type NodeQuarantine struct {
	NodeID              string `json:"node_id"`
	Actor               string `json:"actor"`
	Reason              string `json:"reason"`
	CreatedAt           string `json:"created_at"`
	LiveAttempts        int    `json:"live_attempts"`
	PendingTerminations int    `json:"pending_terminations"`
}

type QuarantineTermination struct {
	AttemptID       string  `json:"attempt_id"`
	ExecutionID     string  `json:"execution_id"`
	PID             *int    `json:"pid"`
	ProcessIdentity *string `json:"process_identity"`
}

func (s *Store) QuarantineNode(ctx context.Context, nodeID, actor, reason string) (NodeQuarantine, error) {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return NodeQuarantine{}, errors.New("node id is required")
	}
	if strings.TrimSpace(actor) == "" {
		actor = "operator"
	}
	if strings.TrimSpace(reason) == "" {
		reason = "operator request"
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return NodeQuarantine{}, err
	}
	defer tx.Rollback()
	if nodeID != AllNodes {
		var exists int
		if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM nodes WHERE id=$1`, nodeID).Scan(&exists); err != nil {
			return NodeQuarantine{}, err
		}
		if exists == 0 {
			return NodeQuarantine{}, fmt.Errorf("%w: node %s", ErrNotFound, nodeID)
		}
	}
	t := now()
	res, err := tx.ExecContext(ctx, `INSERT INTO node_quarantines(node_id,actor,reason,created_at) VALUES($1,$2,$3,$4) ON CONFLICT(node_id) DO NOTHING`, nodeID, actor, reason, t)
	if err != nil {
		return NodeQuarantine{}, err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		if err = appendCoordinationEventTx(ctx, tx, "node_quarantined", nil, "node", nodeID, nil, map[string]any{"actor": actor, "reason": reason}); err != nil {
			return NodeQuarantine{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return NodeQuarantine{}, err
	}
	return s.getNodeQuarantine(ctx, nodeID)
}

func (s *Store) ReleaseNodeQuarantine(ctx context.Context, nodeID, actor string) error {
	if strings.TrimSpace(actor) == "" {
		actor = "operator"
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `DELETE FROM node_quarantines WHERE node_id=$1`, nodeID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: node %s is not quarantined", ErrNotFound, nodeID)
	}
	if err = appendCoordinationEventTx(ctx, tx, "node_quarantine_released", nil, "node", nodeID, nil, map[string]any{"actor": actor}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) getNodeQuarantine(ctx context.Context, nodeID string) (NodeQuarantine, error) {
	all, err := s.ListNodeQuarantines(ctx)
	if err != nil {
		return NodeQuarantine{}, err
	}
	for _, q := range all {
		if q.NodeID == nodeID {
			return q, nil
		}
	}
	return NodeQuarantine{}, ErrNotFound
}

func (s *Store) ListNodeQuarantines(ctx context.Context) ([]NodeQuarantine, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT node_id,actor,reason,created_at FROM node_quarantines ORDER BY created_at,node_id`)
	if err != nil {
		return nil, err
	}
	var out []NodeQuarantine
	for rows.Next() {
		var q NodeQuarantine
		if err = rows.Scan(&q.NodeID, &q.Actor, &q.Reason, &q.CreatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, q)
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	for i := range out {
		if err = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM attempts a JOIN executors x ON x.id=a.executor_id
			WHERE a.state IN('authorized','running','quiescing','exited') AND ($1='*' OR x.node_id=$2)`, out[i].NodeID, out[i].NodeID).Scan(&out[i].LiveAttempts); err != nil {
			return nil, err
		}
		if err = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM quarantine_terminations WHERE state='pending' AND ($1='*' OR node_id=$2)`, out[i].NodeID, out[i].NodeID).Scan(&out[i].PendingTerminations); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func nodeQuarantinedTx(ctx context.Context, tx *sql.Tx, nodeID string) (bool, error) {
	var n int
	err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_quarantines WHERE node_id IN($1,'*')`, nodeID).Scan(&n)
	return n > 0, err
}

func (s *Store) ReconcileNodeQuarantines(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `SELECT a.id,a.execution_id,a.executor_id,x.node_id,e.checkpointable AND a.state='running'
		FROM attempts a
		JOIN executors x ON x.id=a.executor_id
		JOIN execution_requests e ON e.id=a.execution_id
		JOIN leases l ON l.attempt_id=a.id
		WHERE (a.state='running' AND l.state='active' OR a.state='exited' AND l.state='releasing')
		AND EXISTS (SELECT 1 FROM node_quarantines q WHERE q.node_id IN(x.node_id,'*'))`)
	if err != nil {
		return err
	}
	type target struct {
		attemptID, executionID, executorID, nodeID string
		checkpointable                             bool
	}
	var targets []target
	for rows.Next() {
		var t target
		if err = rows.Scan(&t.attemptID, &t.executionID, &t.executorID, &t.nodeID, &t.checkpointable); err != nil {
			rows.Close()
			return err
		}
		targets = append(targets, t)
	}
	if err = rows.Close(); err != nil {
		return err
	}
	var errs []error
	for _, t := range targets {
		if t.checkpointable {
			if _, err := s.EnqueueSuspend(ctx, t.attemptID, "node_quarantine", "node "+t.nodeID+" quarantined"); err != nil && !errors.Is(err, ErrNotFound) {
				errs = append(errs, fmt.Errorf("suspend %s: %w", t.attemptID, err))
			}
			continue
		}
		if err := s.requestQuarantineTermination(ctx, t.attemptID, t.executionID, t.executorID, t.nodeID); err != nil {
			errs = append(errs, fmt.Errorf("terminate %s: %w", t.attemptID, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Store) requestQuarantineTermination(ctx context.Context, attemptID, executionID, executorID, nodeID string) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `INSERT INTO quarantine_terminations(attempt_id,execution_id,executor_id,node_id,state,requested_at) VALUES($1,$2,$3,$4,'pending',$5) ON CONFLICT(attempt_id) DO NOTHING`, attemptID, executionID, executorID, nodeID, now())
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		projectID, err := executionProjectIDTx(ctx, tx, executionID)
		if err != nil {
			return err
		}
		if err = appendCoordinationEventTx(ctx, tx, "quarantine_termination_requested", &projectID, "attempt", attemptID, nil, map[string]any{"execution_id": executionID, "executor_id": executorID, "node_id": nodeID}); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) ListQuarantineTerminations(ctx context.Context, executorID string) ([]QuarantineTermination, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT t.attempt_id,t.execution_id,a.pid,a.process_identity,t.requested_at FROM quarantine_terminations t JOIN attempts a ON a.id=t.attempt_id WHERE t.executor_id=$1 AND t.state='pending'
		UNION ALL SELECT t.attempt_id,t.execution_id,a.pid,a.process_identity,t.requested_at FROM gang_terminations t JOIN attempts a ON a.id=t.attempt_id WHERE t.executor_id=$1 AND t.state='pending'
		UNION ALL SELECT t.attempt_id,t.execution_id,a.pid,a.process_identity,t.requested_at FROM yield_terminations t JOIN attempts a ON a.id=t.attempt_id WHERE t.executor_id=$1 AND t.state='pending'
		ORDER BY 5`, executorID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []QuarantineTermination
	for rows.Next() {
		var t QuarantineTermination
		var pid sql.NullInt64
		var identity sql.NullString
		var requested string
		if err = rows.Scan(&t.AttemptID, &t.ExecutionID, &pid, &identity, &requested); err != nil {
			return nil, err
		}
		if pid.Valid {
			v := int(pid.Int64)
			t.PID = &v
		}
		if identity.Valid {
			t.ProcessIdentity = &identity.String
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (s *Store) MarkQuarantineTerminated(ctx context.Context, attemptID string) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var executionID string
	marked := 0
	for _, t := range []struct{ table, event string }{{"quarantine_terminations", "quarantine_terminated"}, {"gang_terminations", "gang_terminated"}, {"yield_terminations", "yield_terminated"}} {
		err = tx.QueryRowContext(ctx, `SELECT execution_id FROM `+t.table+` WHERE attempt_id=$1`, attemptID).Scan(&executionID)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		} else if err != nil {
			return err
		}
		marked++
		if err = markTerminatedTx(ctx, tx, t.table, t.event, attemptID, executionID); err != nil {
			return err
		}
	}
	if marked == 0 {
		return ErrNotFound
	}
	return tx.Commit()
}

func markTerminatedTx(ctx context.Context, tx *sql.Tx, table, event, attemptID, executionID string) error {
	res, err := tx.ExecContext(ctx, `UPDATE `+table+` SET state='terminated',terminated_at=$1 WHERE attempt_id=$2 AND state='pending'`, now(), attemptID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		projectID, err := executionProjectIDTx(ctx, tx, executionID)
		if err != nil {
			return err
		}
		if err = appendCoordinationEventTx(ctx, tx, event, &projectID, "attempt", attemptID, nil, map[string]any{"execution_id": executionID}); err != nil {
			return err
		}
	}
	return nil
}

const terminationBeforeExit = `(a.exited_at IS NULL OR (t.requested_at)::timestamptz<=(a.exited_at)::timestamptz)`

func quarantineTerminatedTx(ctx context.Context, tx *sql.Tx, attemptID string) (bool, error) {
	var n int
	err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM quarantine_terminations t JOIN attempts a ON a.id=t.attempt_id WHERE t.attempt_id=$1 AND `+terminationBeforeExit, attemptID).Scan(&n)
	return n > 0, err
}
