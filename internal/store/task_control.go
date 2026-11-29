package store

// Task cancel and rerun: the two operator actions on one declared task. Both
// act only through the RunToCompletion@v1 planner's own records (task state,
// planned decisions, the next execution ordinal); neither interprets the
// workflow beyond it.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"kairo/internal/id"
	"kairo/internal/orchestration"
)

// ErrTaskConflict: the task's state (or one of its executions) does not allow
// the requested cancel or rerun.
var ErrTaskConflict = errors.New("task state does not allow this")

// taskConflict is an ErrTaskConflict whose message is only its own text.
type taskConflict struct{ msg string }

func (e taskConflict) Error() string        { return e.msg }
func (e taskConflict) Is(target error) bool { return target == ErrTaskConflict }

type CancelResult struct {
	Task      string   `json:"task"`
	State     string   `json:"state"`
	Withdrawn []string `json:"withdrawn"`
	DryRun    bool     `json:"dry_run"`
}

type RerunResult struct {
	Task      string   `json:"task"`
	State     string   `json:"state"`
	Ordinal   int      `json:"ordinal"`
	Unblocked []string `json:"unblocked"`
	// FromCheckpoint is the checkpoint a rerun from one goes on from.
	FromCheckpoint *RerunCheckpoint `json:"from_checkpoint,omitempty"`
	// SourceSnapshot is the snapshot a rerun in another one runs in.
	SourceSnapshot string `json:"source_snapshot,omitempty"`
	// Paused are the closed gates of the task's scopes (a pause, or the
	// pause --force that stopped it): the rerun waits (scope_gate_closed)
	// until they are opened (kairo task resume, queue or project resume).
	Paused []TaskGate `json:"paused,omitempty"`
}

// RerunCheckpoint is the checkpoint a rerun goes on from: the command
// acknowledged checkpointed with it, its reference, and the node it is on.
type RerunCheckpoint struct {
	CommandID       string `json:"command_id"`
	ContinuationRef string `json:"continuation_ref"`
	Node            string `json:"node"`
}

type taskRow struct {
	scopeID, projectID, queueScopeID, project, queue, name, state, spec string
	result                                                              sql.NullString
}

func loadTaskTx(ctx context.Context, q queryer, project, name string) (taskRow, error) {
	var t taskRow
	err := q.QueryRowContext(ctx, `SELECT t.task_scope_id,t.project_scope_id,ts.parent_id,p.external_key,t.queue_name,t.name,t.state,t.spec_json,t.result_json FROM orchestration_tasks t JOIN coordination_scopes p ON p.id=t.project_scope_id JOIN coordination_scopes ts ON ts.id=t.task_scope_id WHERE p.kind='project' AND p.external_key=$1 AND t.name=$2`, project, name).Scan(&t.scopeID, &t.projectID, &t.queueScopeID, &t.project, &t.queue, &t.name, &t.state, &t.spec, &t.result)
	if errors.Is(err, sql.ErrNoRows) {
		return taskRow{}, ErrNotFound
	}
	return t, err
}

type liveExecution struct {
	id, state string
	started   bool
}

// liveTaskExecutionsTx lists the executions of a task's scope that are not
// terminal, every gang rank included.
func liveTaskExecutionsTx(ctx context.Context, tx *sql.Tx, task taskRow) ([]liveExecution, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,state,started_at IS NOT NULL FROM execution_requests WHERE task_scope_id=$1 AND state!='terminal' ORDER BY submitted_at,id`, task.scopeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []liveExecution
	for rows.Next() {
		var e liveExecution
		if err = rows.Scan(&e.id, &e.state, &e.started); err != nil {
			return nil, err
		}
		e.started = e.started || e.state == "started"
		out = append(out, e)
	}
	return out, rows.Err()
}

// abandonPlannedDecisionsTx makes sure no decision of the task that was planned
// but not submitted is ever submitted (submitOrchestrationDecision checks it
// in the transaction that would submit it).
func abandonPlannedDecisionsTx(ctx context.Context, tx *sql.Tx, taskScopeID string) error {
	_, err := tx.ExecContext(ctx, `UPDATE orchestration_decisions SET state='abandoned' WHERE task_scope_id=$1 AND state='planned'`, taskScopeID)
	return err
}

// CancelTask ends a task that has not started, or whose executions are all
// paused or ended: every execution of it that has not started is withdrawn
// (every gang rank included), no planned execution is submitted any more, and
// the task becomes 'cancelled', which blocks its dependents like a failure. It
// refuses while an execution of the task is started and not terminal. A dry
// run reports what would be withdrawn and changes nothing.
func (s *Store) CancelTask(ctx context.Context, project, name, actor string, dryRun bool) (CancelResult, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return CancelResult{}, err
	}
	defer tx.Rollback()
	task, err := loadTaskTx(ctx, tx, project, name)
	if err != nil {
		return CancelResult{}, err
	}
	out := CancelResult{Task: name, State: "cancelled", Withdrawn: []string{}, DryRun: dryRun}
	switch task.state {
	case "cancelled":
		var previous struct {
			Withdrawn []string `json:"withdrawn"`
		}
		if task.result.Valid && json.Unmarshal([]byte(task.result.String), &previous) == nil && previous.Withdrawn != nil {
			out.Withdrawn = previous.Withdrawn
		}
		return out, nil
	case "succeeded", "failed", "stopped":
		return CancelResult{}, taskConflict{fmt.Sprintf("task %s already ended (%s)", name, task.state)}
	}
	live, err := liveTaskExecutionsTx(ctx, tx, task)
	if err != nil {
		return CancelResult{}, err
	}
	for _, e := range live {
		if e.started {
			return CancelResult{}, taskConflict{fmt.Sprintf("execution %s of %s/%s/%s is running (%s); pause the task first, or end it with task pause --force", e.id, task.project, task.queue, task.name, e.state)}
		}
	}
	if dryRun {
		// None of them started, so a cancel withdraws every one.
		for _, e := range live {
			out.Withdrawn = append(out.Withdrawn, e.id)
		}
		return out, nil
	}
	for _, e := range live {
		withdrawn, err := withdrawExecutionTx(ctx, tx, e.id)
		if err != nil {
			return CancelResult{}, fmt.Errorf("withdraw %s: %w", e.id, err)
		}
		if withdrawn {
			out.Withdrawn = append(out.Withdrawn, e.id)
		}
	}
	if err = abandonPlannedDecisionsTx(ctx, tx, task.scopeID); err != nil {
		return CancelResult{}, err
	}
	if err = updateTaskState(ctx, tx, task.scopeID, "cancelled", map[string]any{"reason": "cancelled", "actor": actor, "withdrawn": out.Withdrawn}); err != nil {
		return CancelResult{}, err
	}
	if err = appendCoordinationEventTx(ctx, tx, "task_cancelled", &task.projectID, "task", task.scopeID, nil, map[string]any{"task": name, "actor": actor, "withdrawn": out.Withdrawn}); err != nil {
		return CancelResult{}, err
	}
	return out, tx.Commit()
}

// RerunTask runs a failed, stopped, cancelled or blocked task's immutable
// declaration again: the task goes back to pending with a rerun ordinal past
// every execution planned for it so far, and the planner submits a new
// execution at that ordinal once its dependencies have succeeded. Every
// transitive dependent blocked only because a dependency did not succeed goes
// back to pending too (the planner blocks it again if another dependency is
// still unsuccessful). A repeated request ID is answered with the first
// answer and reruns nothing. A succeeded task is rerun only from a
// checkpoint it published (RerunOptions.FromCheckpoint: a run that ran to
// its end goes on from its last state, issue #49), and only while no task
// depending on it has an execution on its way (it would read the
// continuation's run as the task's latest).
func (s *Store) RerunTask(ctx context.Context, project, name, actor, requestID string) (RerunResult, error) {
	return s.RerunTaskWith(ctx, project, name, actor, requestID, RerunOptions{})
}

// RerunOptions change what a rerun runs.
type RerunOptions struct {
	// FromCheckpoint: go on from a checkpoint the task published ("latest",
	// or the id of the command acknowledged checkpointed with it): the
	// rerun's execution is a continuation of that checkpoint's reference, on
	// the node of the attempt that published it (a path there), as after a
	// checkpointed suspend (issue #18). Not for a gang. With Source, the
	// program runs in that snapshot and a stream's stages where the
	// checkpoint's ran (orchestration.go).
	FromCheckpoint string
	// Source: run in another snapshot of the task's source than the one it
	// was declared with: "current", the one the project's latest apply sent
	// for that source, or a snapshot id (issue #15: code fixed after the task
	// failed). The execution records the snapshot it runs in.
	Source string
}

// RerunTaskWith is RerunTask with options.
func (s *Store) RerunTaskWith(ctx context.Context, project, name, actor, requestID string, opts RerunOptions) (RerunResult, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return RerunResult{}, err
	}
	defer tx.Rollback()
	task, err := loadTaskTx(ctx, tx, project, name)
	if err != nil {
		return RerunResult{}, err
	}
	if requestID != "" {
		var previous string
		err = tx.QueryRowContext(ctx, `SELECT response_json FROM orchestration_task_reruns WHERE task_scope_id=$1 AND request_id=$2 AND response_json IS NOT NULL`, task.scopeID, requestID).Scan(&previous)
		if err == nil {
			var out RerunResult
			return out, json.Unmarshal([]byte(previous), &out)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return RerunResult{}, err
		}
	} else {
		requestID = id.New("rrn")
	}
	switch task.state {
	case "failed", "stopped", "cancelled", "blocked":
	case "succeeded":
		// a run that ran to its end goes on from its last checkpoint
		// (published by checkpoint_now, issue #49); it is not run again
		if strings.TrimSpace(opts.FromCheckpoint) == "" {
			return RerunResult{}, taskConflict{fmt.Sprintf("task %s succeeded; it is continued from a checkpoint it published (--from-checkpoint), not run again", name)}
		}
		// a task reading its output reads its latest run, which the
		// continuation is: none may be on its way meanwhile
		var dependent, execution, state string
		err = tx.QueryRowContext(ctx, `SELECT t.name,COALESCE(e.id,''),COALESCE(e.state,'') FROM orchestration_task_dependencies d JOIN orchestration_tasks t ON t.task_scope_id=d.task_scope_id
			LEFT JOIN execution_requests e ON e.task_scope_id=t.task_scope_id AND e.state<>'terminal'
			WHERE d.dependency_task_scope_id=$1 AND (e.id IS NOT NULL OR EXISTS(SELECT 1 FROM orchestration_decisions o WHERE o.task_scope_id=t.task_scope_id AND o.state='planned'))
			ORDER BY t.name,e.submitted_at,e.id LIMIT 1`, task.scopeID).Scan(&dependent, &execution, &state)
		if err == nil {
			what := "an execution is planned for it"
			if execution != "" {
				what = fmt.Sprintf("its execution %s is not terminal (%s)", execution, state)
			}
			return RerunResult{}, taskConflict{fmt.Sprintf("task %s depends on %s and %s: %s is continued once that ended", dependent, name, what, name)}
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return RerunResult{}, err
		}
	default:
		return RerunResult{}, taskConflict{fmt.Sprintf("task %s is %s; only failed, stopped, cancelled or blocked tasks can be rerun, and succeeded ones from a checkpoint", name, task.state)}
	}
	live, err := liveTaskExecutionsTx(ctx, tx, task)
	if err != nil {
		return RerunResult{}, err
	}
	if len(live) > 0 {
		return RerunResult{}, taskConflict{fmt.Sprintf("execution %s of %s/%s/%s is not terminal (%s); a task is rerun only once all of its executions ended", live[0].id, task.project, task.queue, task.name, live[0].state)}
	}
	// A terminal execution may still hold its lease: a lost attempt (its
	// executor restarted) keeps a stale one whose processes may still run and
	// write where a rerun would. The rerun waits until every lease is
	// released (for a stale one: kairo resource reconcile once the processes
	// are known to be gone).
	var heldExecution, heldLease, heldState string
	err = tx.QueryRowContext(ctx, `SELECT e.id,l.id,l.state FROM execution_requests e JOIN leases l ON l.execution_id=e.id
		WHERE e.task_scope_id=$1 AND l.state!='released' ORDER BY e.submitted_at,e.id,l.id LIMIT 1`, task.scopeID).Scan(&heldExecution, &heldLease, &heldState)
	if err == nil {
		hint := "wait until it is released"
		if heldState == "stale" {
			hint = "its attempt's processes may still run: once they are gone, release it with kairo resource reconcile"
		}
		return RerunResult{}, taskConflict{fmt.Sprintf("execution %s of %s/%s/%s still holds lease %s (%s); %s", heldExecution, task.project, task.queue, task.name, heldLease, heldState, hint)}
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return RerunResult{}, err
	}
	var template orchestration.Execution
	var templateBody string
	if err = tx.QueryRowContext(ctx, `SELECT execution_template_json FROM orchestration_tasks WHERE task_scope_id=$1`, task.scopeID).Scan(&templateBody); err != nil {
		return RerunResult{}, err
	}
	if err = json.Unmarshal([]byte(templateBody), &template); err != nil {
		return RerunResult{}, err
	}
	snapshot, err := rerunSnapshotTx(ctx, tx, task, template, strings.TrimSpace(opts.Source))
	if err != nil {
		return RerunResult{}, err
	}
	var checkpoint *RerunCheckpoint
	if from := strings.TrimSpace(opts.FromCheckpoint); from != "" {
		if !template.Checkpointable {
			return RerunResult{}, taskConflict{fmt.Sprintf("task %s is not a checkpointable single execution; it is not rerun from a checkpoint", name)}
		}
		// a gang's checkpoint is a round every member published its part
		// of, each member going on from its own: not one reference for all
		if template.Gang != nil {
			return RerunResult{}, taskConflict{fmt.Sprintf("task %s is a gang: it is not rerun from a checkpoint (a gang goes on from one when it is suspended, or lost a member with continue_after_loss)", name)}
		}
		commandID := from
		if from == "latest" {
			commandID = ""
		}
		cp, found, err := taskCheckpointTx(ctx, tx, task.scopeID, commandID)
		if err != nil {
			return RerunResult{}, err
		}
		if !found {
			if commandID == "" {
				return RerunResult{}, taskConflict{fmt.Sprintf("task %s has published no checkpoint to go on from", name)}
			}
			return RerunResult{}, taskConflict{fmt.Sprintf("%s is not a checkpoint task %s published (a command acknowledged checkpointed)", commandID, name)}
		}
		checkpoint = &RerunCheckpoint{CommandID: cp.commandID, ContinuationRef: cp.ref, Node: cp.node}
	}
	ordinal, err := markTaskRerunTx(ctx, tx, task.scopeID, requestID, actor, checkpoint, snapshot)
	if err != nil {
		return RerunResult{}, err
	}
	out := RerunResult{Task: name, State: "pending", Ordinal: ordinal, Unblocked: []string{}, FromCheckpoint: checkpoint, SourceSnapshot: snapshot}
	// a rerun runs only through its scopes' gates: one left closed (by the
	// pause --force that stopped the task, say) is told, not opened
	err = eachRow(ctx, tx, `SELECT s.kind,`+gateCloserColumns+` FROM coordination_scopes s JOIN admission_gates g ON g.scope_id=s.id
		WHERE s.id IN($1,$2,$3) AND g.state='closed' ORDER BY CASE s.kind WHEN 'project' THEN 0 WHEN 'queue' THEN 1 ELSE 2 END`, []any{task.projectID, task.queueScopeID, task.scopeID}, func(rows *sql.Rows) error {
		gate := TaskGate{State: "closed"}
		var closedBy, closedAt sql.NullString
		if err := rows.Scan(&gate.Scope, &closedBy, &closedAt); err != nil {
			return err
		}
		gate.ClosedBy, gate.ClosedAt = closedBy.String, closedAt.String
		out.Paused = append(out.Paused, gate)
		return nil
	})
	if err != nil {
		return RerunResult{}, err
	}
	dependents, err := tx.QueryContext(ctx, `WITH RECURSIVE dependents(id) AS (
	 SELECT task_scope_id FROM orchestration_task_dependencies WHERE dependency_task_scope_id=$1
	 UNION SELECT d.task_scope_id FROM orchestration_task_dependencies d JOIN dependents ON d.dependency_task_scope_id=dependents.id
	)
	SELECT t.task_scope_id,t.name,t.result_json
	FROM orchestration_tasks t JOIN dependents ON dependents.id=t.task_scope_id
	WHERE t.state='blocked'
	ORDER BY t.name`, task.scopeID)
	if err != nil {
		return RerunResult{}, err
	}
	// A dependent is blocked before it runs (it plans an execution only once
	// every dependency succeeded, and a succeeded task stays so): it only goes
	// back to pending.
	type dependent struct{ scopeID, name string }
	var unblock []dependent
	for dependents.Next() {
		var d dependent
		var result sql.NullString
		if err = dependents.Scan(&d.scopeID, &d.name, &result); err != nil {
			dependents.Close()
			return RerunResult{}, err
		}
		var blocked struct {
			Reason string `json:"reason"`
		}
		if result.Valid && json.Unmarshal([]byte(result.String), &blocked) == nil && blocked.Reason == "dependency did not succeed" {
			unblock = append(unblock, d)
		}
	}
	if err = dependents.Close(); err != nil {
		return RerunResult{}, err
	}
	for _, d := range unblock {
		if err = updateTaskState(ctx, tx, d.scopeID, "pending", nil); err != nil {
			return RerunResult{}, err
		}
		out.Unblocked = append(out.Unblocked, d.name)
	}
	response, err := json.Marshal(out)
	if err != nil {
		return RerunResult{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE orchestration_task_reruns SET response_json=$1 WHERE task_scope_id=$2 AND execution_ordinal=$3`, string(response), task.scopeID, ordinal); err != nil {
		return RerunResult{}, err
	}
	if err = appendCoordinationEventTx(ctx, tx, "task_rerun", &task.projectID, "task", task.scopeID, nil, map[string]any{"task": name, "actor": actor, "request_id": requestID, "ordinal": ordinal, "unblocked": out.Unblocked, "from_checkpoint": checkpoint}); err != nil {
		return RerunResult{}, err
	}
	return out, tx.Commit()
}

// markTaskRerunTx puts a task back to pending with the ordinal its rerun
// execution gets: past every decision ever planned for it, abandoned ones
// included, so the decision is new and nothing earlier is read as its outcome.
func markTaskRerunTx(ctx context.Context, tx *sql.Tx, taskScopeID, requestID, actor string, checkpoint *RerunCheckpoint, snapshot string) (int, error) {
	var ordinal int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(execution_ordinal)+1,0) FROM orchestration_decisions WHERE task_scope_id=$1`, taskScopeID).Scan(&ordinal); err != nil {
		return 0, err
	}
	var predecessor sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT execution_id FROM orchestration_task_executions WHERE task_scope_id=$1 ORDER BY execution_ordinal DESC LIMIT 1`, taskScopeID).Scan(&predecessor)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if err = abandonPlannedDecisionsTx(ctx, tx, taskScopeID); err != nil {
		return 0, err
	}
	stamp := now()
	if _, err = tx.ExecContext(ctx, `UPDATE orchestration_tasks SET state='pending',result_json=NULL,rerun_ordinal=$1,updated_at=$2 WHERE task_scope_id=$3`, ordinal, stamp, taskScopeID); err != nil {
		return 0, err
	}
	var node, commandID, ref any
	if checkpoint != nil {
		node, commandID, ref = checkpoint.Node, checkpoint.CommandID, checkpoint.ContinuationRef
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO orchestration_task_reruns(task_scope_id,execution_ordinal,request_id,actor,predecessor_execution_id,created_at,node_id,checkpoint_command_id,continuation_ref,source_snapshot_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, taskScopeID, ordinal, requestID, actor, predecessor, stamp, node, commandID, ref, nullable(snapshot)); err != nil {
		return 0, err
	}
	return ordinal, nil
}

// rerunTriggerTx is the trigger of a rerun decision: the request that asked
// for it and the execution it follows, and for a rerun from a checkpoint
// that checkpoint, whose reference is returned as the continuation.
func rerunTriggerTx(ctx context.Context, tx *sql.Tx, taskScopeID string, ordinal int) (map[string]any, *string, error) {
	var requestID string
	var predecessor, commandID, ref, snapshot sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT request_id,predecessor_execution_id,checkpoint_command_id,continuation_ref,source_snapshot_id FROM orchestration_task_reruns WHERE task_scope_id=$1 AND execution_ordinal=$2`, taskScopeID, ordinal).Scan(&requestID, &predecessor, &commandID, &ref, &snapshot); err != nil {
		return nil, nil, err
	}
	trigger := map[string]any{"request_id": requestID}
	if predecessor.Valid {
		trigger["predecessor_execution_id"] = predecessor.String
	}
	if snapshot.Valid {
		trigger["source_snapshot_id"] = snapshot.String
	}
	if !ref.Valid {
		return trigger, nil, nil
	}
	trigger["command_id"], trigger["continuation_ref"] = commandID.String, ref.String
	return trigger, &ref.String, nil
}

type CheckpointResult struct {
	Task     string   `json:"task"`
	Commands []string `json:"commands"`
}

// CheckpointTask asks every running attempt of a task (every gang rank) to
// publish a checkpoint at its next safe point and carry on: a checkpoint
// command, which leaves the attempt running and its lease active (AckCommand)
// and whose checkpoint is not the attempt's continuation. An attempt with a
// checkpoint already in flight gets no second one; its command is returned.
// It refuses a task none of whose executions is running, or whose executions
// are not checkpointable (they implement no safe point).
func (s *Store) CheckpointTask(ctx context.Context, project, name, actor string) (CheckpointResult, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return CheckpointResult{}, err
	}
	defer tx.Rollback()
	task, err := loadTaskTx(ctx, tx, project, name)
	if err != nil {
		return CheckpointResult{}, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT e.id,e.checkpointable,a.id,a.coordination_epoch,l.id FROM execution_requests e
		JOIN attempts a ON a.execution_id=e.id AND a.state='running'
		JOIN leases l ON l.attempt_id=a.id AND l.state='active'
		WHERE e.task_scope_id=$1 AND e.state='started' ORDER BY e.submitted_at,e.id`, task.scopeID)
	if err != nil {
		return CheckpointResult{}, err
	}
	type target struct {
		executionID, attemptID, leaseID string
		checkpointable                  bool
		epoch                           int64
	}
	var targets []target
	for rows.Next() {
		var t target
		if err = rows.Scan(&t.executionID, &t.checkpointable, &t.attemptID, &t.epoch, &t.leaseID); err != nil {
			rows.Close()
			return CheckpointResult{}, err
		}
		targets = append(targets, t)
	}
	if err = rows.Close(); err != nil {
		return CheckpointResult{}, err
	}
	if len(targets) == 0 {
		return CheckpointResult{}, taskConflict{fmt.Sprintf("task %s/%s/%s has no running attempt to checkpoint", task.project, task.queue, task.name)}
	}
	out := CheckpointResult{Task: name, Commands: []string{}}
	for _, t := range targets {
		if !t.checkpointable {
			return CheckpointResult{}, taskConflict{fmt.Sprintf("execution %s of %s/%s/%s is not checkpointable", t.executionID, task.project, task.queue, task.name)}
		}
		var existing string
		err = tx.QueryRowContext(ctx, `SELECT id FROM commands WHERE attempt_id=$1 AND kind='checkpoint' AND state IN('pending','accepted','checkpointing')`, t.attemptID).Scan(&existing)
		if err == nil {
			out.Commands = append(out.Commands, existing)
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return CheckpointResult{}, err
		}
		commandID, stamp := id.New("cmd"), now()
		reason := "checkpoint requested by " + actor
		if _, err = tx.ExecContext(ctx, `INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'checkpoint','operator_checkpoint',$6,'pending',$7,$8)`, commandID, t.executionID, t.attemptID, t.leaseID, t.epoch, reason, stamp, stamp); err != nil {
			return CheckpointResult{}, err
		}
		if err = appendCoordinationEventTx(ctx, tx, "checkpoint_requested", &task.projectID, "command", commandID, &t.epoch, map[string]any{"execution_id": t.executionID, "attempt_id": t.attemptID, "lease_id": t.leaseID, "task": name, "actor": actor}); err != nil {
			return CheckpointResult{}, err
		}
		out.Commands = append(out.Commands, commandID)
	}
	return out, tx.Commit()
}

// GetCommand returns one command with the payload of its latest state (a
// checkpointed checkpoint carries the published checkpoint_ref there as
// continuation_ref).
func (s *Store) GetCommand(ctx context.Context, commandID string) (Command, error) {
	var c Command
	var payload string
	err := s.db.QueryRowContext(ctx, `SELECT id,execution_id,attempt_id,kind,origin,reason,state,delivery_count,created_at,payload_json FROM commands WHERE id=$1`, commandID).Scan(&c.ID, &c.ExecutionID, &c.AttemptID, &c.Kind, &c.Origin, &c.Reason, &c.State, &c.DeliveryCount, &c.CreatedAt, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Command{}, ErrNotFound
	}
	c.Payload = json.RawMessage(payload)
	return c, err
}

// rerunSnapshotTx is the snapshot a rerun of task runs in instead of its own
// (RerunOptions.Source; "" for its own): the one the project's latest apply
// sent for the task's source ("current"), or a snapshot of that source by id.
func rerunSnapshotTx(ctx context.Context, tx *sql.Tx, task taskRow, template orchestration.Execution, source string) (string, error) {
	if source == "" {
		return "", nil
	}
	if template.Source == "" {
		return "", taskConflict{fmt.Sprintf("task %s runs in no source; it has no snapshot to change", task.name)}
	}
	if source == "current" {
		var id string
		err := tx.QueryRowContext(ctx, `SELECT snapshot_id FROM project_sources WHERE project_scope_id=$1 AND source_name=$2`, task.projectID, template.Source).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return "", taskConflict{fmt.Sprintf("project %s has applied no snapshot of source %q yet", task.project, template.Source)}
		}
		return id, err
	}
	var project, sourceName sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT project,source_name FROM source_snapshots WHERE id=$1`, source).Scan(&project, &sourceName)
	if errors.Is(err, sql.ErrNoRows) {
		return "", taskConflict{fmt.Sprintf("snapshot %s is not one the daemon keeps", source)}
	}
	if err != nil {
		return "", err
	}
	if project.Valid && project.String != task.project || sourceName.Valid && sourceName.String != template.Source {
		return "", taskConflict{fmt.Sprintf("snapshot %s is of %s source %q, not of %s source %q", source, project.String, sourceName.String, task.project, template.Source)}
	}
	return source, nil
}

// rerunNodeTx is the node a task's rerun at ordinal is to be planned onto
// ("" for none: a rerun asked for by hand).
func rerunNodeTx(ctx context.Context, tx *sql.Tx, taskScopeID string, ordinal int) (string, error) {
	var node sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT node_id FROM orchestration_task_reruns WHERE task_scope_id=$1 AND execution_ordinal=$2`, taskScopeID, ordinal).Scan(&node)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return node.String, err
}
