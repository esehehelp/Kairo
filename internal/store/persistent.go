package store

// Persistent tasks (policy Persistent@v1): work that does not end by itself,
// a server. Kairo minimizes the finite tasks' completion times; a persistent
// task is outside that sum and is never in a finite task's way. It may be
// killed at any time and started again at any time:
//
//   - its execution yields what a waiting finite execution needs (GPUs, RAM,
//     a host port, CPU: planner.go), killed: the executor stops its process
//     tree gracefully, then kills what is left (yield_terminations, carried
//     out as a quarantine termination);
//   - a pause kills it too (control.go), and its next execution waits for
//     the gate;
//   - whenever its execution ended (killed, quarantined, lost, its own exit)
//     and nothing of it holds resources, its task runs again (orchestration
//     reason persistent_restart); one that keeps ending soon after it started
//     waits longer before each start (persistentRestartDelay);
//   - only a forced pause stops it for good (the task is stopped; a rerun
//     starts it again).

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// The policy_id of an orchestration task: its declared policy without the
// version (policy_version).
const (
	policyRunToCompletion = "RunToCompletion"
	policyPersistent      = "Persistent"
)

// policyID is the policy_id a task declared with policy (Name@vN) is stored
// with.
func policyID(policy string) string {
	name, _, _ := strings.Cut(policy, "@")
	return name
}

// A persistent task that ended within persistentShortRun of its start (not
// killed for room or by a quarantine) is started again only after a delay:
// persistentFirstDelay for the first such end in a row, doubled for each
// further one, up to persistentMaxDelay.
const (
	persistentShortRun   = 10 * time.Minute
	persistentFirstDelay = 30 * time.Second
	persistentMaxDelay   = 30 * time.Minute
)

// requestYieldTerminationTx asks the executor of a persistent execution's
// attempt to kill it (reason: for what), once.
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

// killPersistent asks the executor of a persistent execution's attempt to
// kill it (reason: for what), once.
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

// planPersistentTask is planProjectTask for a persistent task whose current
// execution is terminal (and not force-stopped or withdrawn): it runs again
// once nothing of the execution holds resources, after a delay when it keeps
// ending soon after it started.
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
		if lost {
			origin = "attempt_lost"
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

// persistentRestartDelayTx is how long after its latest execution ended
// (ended) a persistent task waits before it runs again: none unless that
// execution ended within persistentShortRun of its start (or before it
// started) by itself; then persistentFirstDelay, doubled for each earlier one
// in a row that did too, up to persistentMaxDelay. Ends Kairo caused (a kill
// for room, a quarantine) do not count.
func persistentRestartDelayTx(ctx context.Context, tx *sql.Tx, taskScopeID string) (time.Duration, time.Time, error) {
	rows, err := tx.QueryContext(ctx, `SELECT COALESCE(a.started_at,''),COALESCE(e.terminal_at,''),
		a.id IS NOT NULL AND (EXISTS(SELECT 1 FROM yield_terminations y WHERE y.attempt_id=a.id) OR EXISTS(SELECT 1 FROM quarantine_terminations q WHERE q.attempt_id=a.id))
		FROM orchestration_task_executions te JOIN execution_requests e ON e.id=te.execution_id LEFT JOIN attempts a ON a.execution_id=e.id
		WHERE te.task_scope_id=$1 AND e.state='terminal' ORDER BY te.execution_ordinal DESC LIMIT 12`, taskScopeID)
	if err != nil {
		return 0, time.Time{}, err
	}
	defer rows.Close()
	var latest time.Time
	short := 0
	for first := true; rows.Next(); first = false {
		var started, ended string
		var killed bool
		if err := rows.Scan(&started, &ended, &killed); err != nil {
			return 0, time.Time{}, err
		}
		end, _ := time.Parse(time.RFC3339Nano, ended)
		if first {
			latest = end
		}
		start, err := time.Parse(time.RFC3339Nano, started)
		if killed || err == nil && end.Sub(start) >= persistentShortRun {
			break
		}
		short++
	}
	if err := rows.Err(); err != nil {
		return 0, time.Time{}, err
	}
	if short == 0 {
		return 0, latest, nil
	}
	delay := persistentFirstDelay
	for i := 1; i < short && delay < persistentMaxDelay; i++ {
		delay *= 2
	}
	return min(delay, persistentMaxDelay), latest, nil
}
