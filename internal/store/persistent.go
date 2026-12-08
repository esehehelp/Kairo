package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

const (
	policyRunToCompletion  = "RunToCompletion"
	policyPersistent       = "Persistent"
	policyPersistentStrong = "PersistentStrong"
)

func isPersistentPolicy(policyID string) bool {
	return policyID == policyPersistent || policyID == policyPersistentStrong
}

func policyID(policy string) string {
	name, _, _ := strings.Cut(policy, "@")
	return name
}

const (
	persistentShortRun   = 10 * time.Minute
	persistentFirstDelay = 30 * time.Second
	persistentMaxDelay   = 30 * time.Minute
)

func requestYieldTerminationTx(ctx context.Context, tx *sql.Tx, attemptID, executionID, executorID, nodeID, reason string) (bool, error) {
	res, err := tx.ExecContext(ctx, `INSERT INTO yield_terminations(attempt_id,execution_id,executor_id,node_id,reason,state,requested_at) VALUES($1,$2,$3,$4,$5,'pending',$6) ON CONFLICT(attempt_id) DO NOTHING`, attemptID, executionID, executorID, nodeID, reason, now())
	if err != nil {
		return false, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return false, nil
	}
	projectID, err := executionProjectIDTx(ctx, tx, executionID)
	if err != nil {
		return false, err
	}
	return true, appendCoordinationEventTx(ctx, tx, "yield_termination_requested", &projectID, "attempt", attemptID, nil, map[string]any{"execution_id": executionID, "executor_id": executorID, "node_id": nodeID, "reason": reason})
}

func (s *Store) killPersistent(ctx context.Context, attemptID, executionID, reason string) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var executorID, nodeID string
	if err := tx.QueryRowContext(ctx, `SELECT a.executor_id,x.node_id FROM attempts a JOIN executors x ON x.id=a.executor_id WHERE a.id=$1`, attemptID).Scan(&executorID, &nodeID); err != nil {
		return err
	}
	if _, err := requestYieldTerminationTx(ctx, tx, attemptID, executionID, executorID, nodeID, reason); err != nil {
		return err
	}
	return tx.Commit()
}

func planPersistentTask(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, current currentTaskExecution) error {
	origin := "exit"
	if current.AttemptID != nil {
		lost := current.AttemptState != nil && *current.AttemptState == "lost"
		released := current.LeaseState == nil || *current.LeaseState == "released"
		if lost && !released {
			return updateTaskState(ctx, tx, task.taskScopeID, "running", map[string]any{"reason": "attempt identity lost: started again once its lease is released", "execution_id": current.ExecutionID, "attempt_id": current.AttemptID})
		}
		if !lost && (current.AttemptState == nil || *current.AttemptState != "quiesced" || !released) {
			return nil
		}
		var yielded, quarantined bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM yield_terminations WHERE attempt_id=$1),EXISTS(SELECT 1 FROM quarantine_terminations WHERE attempt_id=$1)`, *current.AttemptID).Scan(&yielded, &quarantined); err != nil {
			return err
		}
		switch {
		case yielded:
			origin = "yield"
		case quarantined:
			origin = "node_quarantine"
		case lost:
			origin = "attempt_lost"
		case ramExceeded(current):
			return restartAfterOOMTx(ctx, tx, task, current)
		}
	}
	delay, ended, err := persistentRestartDelayTx(ctx, tx, task.taskScopeID)
	if err != nil {
		return err
	}
	if at := ended.Add(delay); delay > 0 && at.After(time.Now()) {
		return updateTaskState(ctx, tx, task.taskScopeID, "pending", map[string]any{"reason": fmt.Sprintf("ended soon after it started, again: started again from %s", at.UTC().Format(time.RFC3339)), "execution_id": current.ExecutionID})
	}
	trigger := map[string]any{"predecessor_execution_id": current.ExecutionID, "origin": origin}
	if current.AttemptID != nil {
		trigger["attempt_id"] = *current.AttemptID
	}
	return planOrBlock(ctx, tx, task, current.Ordinal+1, "persistent_restart", trigger, nil)
}

func persistentRestartDelayTx(ctx context.Context, tx *sql.Tx, taskScopeID string) (time.Duration, time.Time, error) {
	rows, err := tx.QueryContext(ctx, `SELECT COALESCE(a.started_at,''),COALESCE(e.terminal_at,''),
		a.id IS NOT NULL AND (EXISTS(SELECT 1 FROM yield_terminations y WHERE y.attempt_id=a.id) OR EXISTS(SELECT 1 FROM quarantine_terminations q WHERE q.attempt_id=a.id)),
		a.id IS NOT NULL AND EXISTS(SELECT 1 FROM yield_terminations y WHERE y.attempt_id=a.id AND y.reason LIKE '`+roomFor+`%')
		FROM orchestration_task_executions te JOIN execution_requests e ON e.id=te.execution_id LEFT JOIN attempts a ON a.execution_id=e.id
		WHERE te.task_scope_id=$1 AND e.state='terminal' ORDER BY te.execution_ordinal DESC LIMIT 12`, taskScopeID)
	if err != nil {
		return 0, time.Time{}, err
	}
	defer rows.Close()
	var latest time.Time
	short, killedSoon := 0, 0
	for first := true; rows.Next(); first = false {
		var started, ended string
		var killed, forRoom bool
		if err := rows.Scan(&started, &ended, &killed, &forRoom); err != nil {
			return 0, time.Time{}, err
		}
		end, _ := time.Parse(time.RFC3339Nano, ended)
		if first {
			latest = end
		}
		start, err := time.Parse(time.RFC3339Nano, started)
		ranLong := err == nil && end.Sub(start) >= persistentShortRun
		if forRoom && !ranLong && short == 0 {
			killedSoon++
			continue
		}
		if killed || ranLong || killedSoon > 0 {
			break
		}
		short++
	}
	if err := rows.Err(); err != nil {
		return 0, time.Time{}, err
	}
	return max(doubled(persistentFirstDelay, short), doubled(roomGrace, killedSoon)), latest, nil
}

func doubled(delay time.Duration, times int) time.Duration {
	if times == 0 {
		return 0
	}
	for i := 1; i < times && delay < persistentMaxDelay; i++ {
		delay *= 2
	}
	return min(delay, persistentMaxDelay)
}
