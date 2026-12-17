package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

const RAMExceededSignal = "ram_exceeded"

func ramExceeded(current currentTaskExecution) bool {
	return current.ExitSignal != nil && *current.ExitSignal == RAMExceededSignal
}

func restartAfterOOMTx(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, current currentTaskExecution) error {
	state := map[string]any{"execution_id": current.ExecutionID, "exit_code": current.ExitCode, "exit_signal": current.ExitSignal}
	var peak int64
	var node string
	if current.AttemptID != nil {
		state["attempt_id"] = *current.AttemptID
		err := tx.QueryRowContext(ctx, `SELECT COALESCE(u.ram_held_peak_bytes,u.ram_peak_bytes,0),x.node_id FROM attempts a JOIN executors x ON x.id=a.executor_id
			LEFT JOIN attempt_usage u ON u.attempt_id=a.id WHERE a.id=$1`, *current.AttemptID).Scan(&peak, &node)
		if err != nil {
			return err
		}
	}
	ran := peak
	inARow, counting := 0, true
	err := eachRow(ctx, tx, `SELECT o.reason,COALESCE((d.trigger_json::jsonb->>'ram_peak_bytes')::bigint,0) FROM orchestration_task_executions o
		JOIN orchestration_decisions d ON d.decision_key=o.decision_key
		WHERE o.task_scope_id=$1 AND o.execution_ordinal<=$2 ORDER BY o.execution_ordinal DESC`, []any{task.taskScopeID, current.Ordinal}, func(rows *sql.Rows) error {
		var reason string
		var before int64
		if err := rows.Scan(&reason, &before); err != nil {
			return err
		}
		peak = max(peak, before)
		counting = counting && reason == "oom_restart"
		if counting {
			inARow++
		}
		return nil
	})
	if err != nil {
		return err
	}
	ranOut := fmt.Sprintf("it ran out of memory on %s, holding %s", node, formatBytes(ran))
	if inARow+1 >= oomRestartsInARow {
		state["reason"] = fmt.Sprintf("%s; it ran out of memory %d times in a row, so it is not started again", ranOut, inARow+1)
		return updateTaskState(ctx, tx, task.taskScopeID, "failed", state)
	}
	need := ramToAdmit(peak)
	largest, on, err := largestRAMTx(ctx, tx)
	if err != nil {
		return err
	}
	if largest > 0 && need > largest {
		state["reason"] = fmt.Sprintf("%s; a run that held %s needs %s, more than any node has (the most is %s, on %s)", ranOut, formatBytes(peak), formatBytes(need), formatBytes(largest), on)
		return updateTaskState(ctx, tx, task.taskScopeID, "failed", state)
	}
	trigger := map[string]any{"predecessor_execution_id": current.ExecutionID, "origin": "out_of_memory", "node": node, "ram_peak_bytes": peak}
	if current.AttemptID != nil {
		trigger["attempt_id"] = *current.AttemptID
	}
	checkpoint, found, err := sinceStartCheckpointTx(ctx, tx, task.taskScopeID)
	if err != nil {
		return err
	}
	if !found {
		return planOrBlock(ctx, tx, task, current.Ordinal+1, "oom_restart", trigger, nil)
	}
	trigger["command_id"], trigger["continuation_ref"] = checkpoint.commandID, checkpoint.ref
	return planOrBlock(ctx, tx, task, current.Ordinal+1, "oom_restart", trigger, &checkpoint.ref)
}

func largestRAMTx(ctx context.Context, tx *sql.Tx) (int64, string, error) {
	var largest int64
	var on string
	err := eachRow(ctx, tx, `SELECT ri.node_id,COALESCE(o.total_bytes,0),COALESCE(o.evidence_json,'') FROM resource_instances ri
		JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=ri.id ORDER BY id DESC LIMIT 1)
		WHERE ri.kind='ram' AND ri.admin_state='enabled' ORDER BY ri.node_id`, nil, func(rows *sql.Rows) error {
		var node, evidence string
		var total int64
		if err := rows.Scan(&node, &total, &evidence); err != nil {
			return err
		}
		var e struct {
			FloorBytes int64 `json:"floor_bytes"`
		}
		_ = json.Unmarshal([]byte(evidence), &e)
		if room := total - max(e.FloorBytes, 0); room > largest {
			largest, on = room, node
		}
		return nil
	})
	return largest, on, err
}
