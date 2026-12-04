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
	err := eachRow(ctx, tx, `SELECT node_id,detail_json FROM node_alerts WHERE kind=$1 ORDER BY node_id,subject`, []any{AlertContainerEngine}, func(rows *sql.Rows) error {
		var nodeID, detail string
		if err := rows.Scan(&nodeID, &detail); err != nil {
			return err
		}
		var d struct {
			Problem string `json:"problem"`
		}
		_ = json.Unmarshal([]byte(detail), &d)
		if d.Problem == "" {
			d.Problem = "unknown"
		}
		if out[nodeID] == "" {
			out[nodeID] = d.Problem
		}
		return nil
	})
	return out, err
}

func launchRestartsInARowTx(ctx context.Context, tx *sql.Tx, taskScopeID string) (int, error) {
	n, stop := 0, false
	err := eachRow(ctx, tx, `SELECT COALESCE(trigger_json::jsonb->>'origin','') FROM orchestration_decisions WHERE task_scope_id=$1 ORDER BY execution_ordinal DESC LIMIT $2`,
		[]any{taskScopeID, launchRestartsInARow + 1}, func(rows *sql.Rows) error {
			var origin string
			if err := rows.Scan(&origin); err != nil {
				return err
			}
			if origin != notStartedOrigin {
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
	n, err := launchRestartsInARowTx(ctx, tx, task.taskScopeID)
	if err != nil || n >= launchRestartsInARow {
		return false, err
	}
	reason, body := "initial", "{}"
	err = tx.QueryRowContext(ctx, `SELECT reason,trigger_json FROM orchestration_decisions WHERE execution_id=$1`, current.ExecutionID).Scan(&reason, &body)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	var before map[string]any
	_ = json.Unmarshal([]byte(body), &before)
	trigger := map[string]any{"predecessor_execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "origin": notStartedOrigin, "exit_code": current.ExitCode, "restarts_in_a_row": n + 1}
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
	return true, planOrBlock(ctx, tx, task, current.Ordinal+1, reason, trigger, continuation)
}
