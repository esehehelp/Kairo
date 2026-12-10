package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const (
	AlertContainerEngine = "container_engine"
	NotStartedSignal     = "not_started"
	notStartedOrigin     = "container_not_started"
	launchRestartsInARow = 2
	lostBeforeStart      = "lost_before_start"
	lostRestartsInARow   = 3
	tryAgainExit         = 75
	tryAgainOrigin       = "exit_try_again"
	tryAgainsInARow      = 3
	maxEngineProblem     = 1000
)

func (s *Store) RecordEngineHealth(ctx context.Context, executorID, problem string) error {
	if len(problem) > maxEngineProblem {
		problem = problem[:maxEngineProblem]
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var nodeID string
	err = tx.QueryRowContext(ctx, `SELECT node_id FROM executors WHERE id=$1`, executorID).Scan(&nodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	var current string
	err = tx.QueryRowContext(ctx, `SELECT detail_json FROM node_alerts WHERE node_id=$1 AND kind=$2 AND subject=$3`, nodeID, AlertContainerEngine, executorID).Scan(&current)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	existed := err == nil
	if problem == "" {
		if !existed {
			return tx.Commit()
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM node_alerts WHERE node_id=$1 AND kind=$2 AND subject=$3`, nodeID, AlertContainerEngine, executorID); err != nil {
			return err
		}
		if err = appendCoordinationEventTx(ctx, tx, "container_engine_recovered", nil, "executor", executorID, nil, map[string]string{"node_id": nodeID}); err != nil {
			return err
		}
		return tx.Commit()
	}
	detail, _ := json.Marshal(map[string]string{"message": "the container engine of executor " + executorID + " fails, so nothing is placed there: " + problem, "problem": problem})
	if existed && current == string(detail) {
		return tx.Commit()
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO node_alerts(node_id,kind,subject,detail_json,since) VALUES($1,$2,$3,$4,$5)
		ON CONFLICT(node_id,kind,subject) DO UPDATE SET detail_json=excluded.detail_json`, nodeID, AlertContainerEngine, executorID, string(detail), now()); err != nil {
		return err
	}
	if !existed {
		if err = appendCoordinationEventTx(ctx, tx, "container_engine_failing", nil, "executor", executorID, nil, map[string]string{"node_id": nodeID, "problem": problem}); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func failingEnginesTx(ctx context.Context, tx *sql.Tx) (map[string]string, error) {
	out := map[string]string{}
	err := eachRow(ctx, tx, `SELECT subject,detail_json FROM node_alerts WHERE kind=$1 ORDER BY node_id,subject`, []any{AlertContainerEngine}, func(rows *sql.Rows) error {
		var executorID, detail string
		if err := rows.Scan(&executorID, &detail); err != nil {
			return err
		}
		var d struct {
			Problem string `json:"problem"`
		}
		_ = json.Unmarshal([]byte(detail), &d)
		if d.Problem == "" {
			d.Problem = "unknown"
		}
		out[executorID] = d.Problem
		return nil
	})
	return out, err
}

func restartsInARowTx(ctx context.Context, tx *sql.Tx, taskScopeID, want string, limit int) (int, error) {
	n, stop := 0, false
	err := eachRow(ctx, tx, `SELECT COALESCE(trigger_json::jsonb->>'origin','') FROM orchestration_decisions WHERE task_scope_id=$1 ORDER BY execution_ordinal DESC LIMIT $2`,
		[]any{taskScopeID, limit + 1}, func(rows *sql.Rows) error {
			var origin string
			if err := rows.Scan(&origin); err != nil {
				return err
			}
			if origin != want {
				stop = true
			}
			if !stop {
				n++
			}
			return nil
		})
	return n, err
}

func restartNotStartedTx(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, current currentTaskExecution) (bool, error) {
	if current.ExitSignal == nil || *current.ExitSignal != NotStartedSignal || current.AttemptID == nil {
		return false, nil
	}
	n, err := restartsInARowTx(ctx, tx, task.taskScopeID, notStartedOrigin, launchRestartsInARow)
	if err != nil || n >= launchRestartsInARow {
		return false, err
	}
	return true, planSameStartTx(ctx, tx, task, current, notStartedOrigin, n)
}

func exitedTryAgain(current currentTaskExecution) bool {
	return current.ExitCode != nil && *current.ExitCode == tryAgainExit && (current.ExitSignal == nil || *current.ExitSignal == "") &&
		current.TerminalCause != nil && *current.TerminalCause == "process_exit"
}

func restartTryAgainTx(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, current currentTaskExecution) (bool, error) {
	if !exitedTryAgain(current) || current.AttemptID == nil {
		return false, nil
	}
	n, err := restartsInARowTx(ctx, tx, task.taskScopeID, tryAgainOrigin, tryAgainsInARow)
	if err != nil || n >= tryAgainsInARow {
		return false, err
	}
	return true, planSameStartTx(ctx, tx, task, current, tryAgainOrigin, n)
}

func restartLostBeforeStartTx(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, current currentTaskExecution) (bool, error) {
	if current.AttemptID == nil || current.TerminalCause == nil || *current.TerminalCause != "executor_identity_lost" || current.ExitCode != nil {
		return false, nil
	}
	var never bool
	if err := tx.QueryRowContext(ctx, `SELECT `+attemptNeverStarted+` FROM attempts a WHERE a.id=$1`, *current.AttemptID).Scan(&never); err != nil || !never {
		return false, err
	}
	n, err := restartsInARowTx(ctx, tx, task.taskScopeID, lostBeforeStart, lostRestartsInARow)
	if err != nil || n >= lostRestartsInARow {
		return false, err
	}
	if (current.AttemptState != nil && *current.AttemptState == "lost") || (current.LeaseState != nil && *current.LeaseState != "released") {
		return true, updateTaskState(ctx, tx, task.taskScopeID, "running", map[string]any{"reason": "attempt identity lost before its process started: started again once its lease is released", "execution_id": current.ExecutionID, "attempt_id": current.AttemptID})
	}
	return true, planSameStartTx(ctx, tx, task, current, lostBeforeStart, n)
}

func planSameStartTx(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, current currentTaskExecution, origin string, n int) error {
	reason, body := "initial", "{}"
	err := tx.QueryRowContext(ctx, `SELECT reason,trigger_json FROM orchestration_decisions WHERE execution_id=$1`, current.ExecutionID).Scan(&reason, &body)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var before map[string]any
	_ = json.Unmarshal([]byte(body), &before)
	trigger := map[string]any{"predecessor_execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "origin": origin, "exit_code": current.ExitCode, "restarts_in_a_row": n + 1}
	var continuation *string
	switch reason {
	case "continuation", "loss_continuation", "failure_continuation":
		for _, k := range []string{"command_id", "continuation_ref", "node"} {
			if v, ok := before[k]; ok {
				trigger[k] = v
			}
		}
		if ref, _ := before["continuation_ref"].(string); ref != "" {
			continuation = &ref
		} else {
			reason = "launch_restart"
		}
	default:
		reason = "launch_restart"
	}
	return planOrBlock(ctx, tx, task, current.Ordinal+1, reason, trigger, continuation)
}
