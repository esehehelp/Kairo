package store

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

var ErrTaskConflict = errors.New("task state does not allow this")

type taskConflict struct{ msg string }

func (e taskConflict) Error() string        { return e.msg }
func (e taskConflict) Is(target error) bool { return target == ErrTaskConflict }

type CancelResult struct {
	Task      string   `json:"task"`
	State     string   `json:"state"`
	Withdrawn []string `json:"withdrawn"`
	Stopping  []string `json:"stopping,omitempty"`
	DryRun    bool     `json:"dry_run"`
}

const persistentNotPaused = "a persistent task is not paused: cancel it (kairo task cancel) and run it again (kairo task rerun), which opens a task gate closed before"

func persistentTaskOfScopeTx(ctx context.Context, q queryer, scopeID string) (string, bool, error) {
	var name, policy string
	err := q.QueryRowContext(ctx, `SELECT name,policy_id FROM orchestration_tasks WHERE task_scope_id=$1`, scopeID).Scan(&name, &policy)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return name, isPersistentPolicy(policy), nil
}

func stopPersistentExecutionTx(ctx context.Context, tx *sql.Tx, executionID, reason string) error {
	type running struct{ attempt, executor, node string }
	var attempts []running
	err := eachRow(ctx, tx, `SELECT a.id,a.executor_id,x.node_id FROM attempts a JOIN executors x ON x.id=a.executor_id WHERE a.execution_id=$1 AND a.state IN('authorized','running') ORDER BY a.id`, []any{executionID}, func(rows *sql.Rows) error {
		var r running
		if err := rows.Scan(&r.attempt, &r.executor, &r.node); err != nil {
			return err
		}
		attempts = append(attempts, r)
		return nil
	})
	if err != nil {
		return err
	}
	for _, r := range attempts {
		if _, err := requestYieldTerminationTx(ctx, tx, r.attempt, executionID, r.executor, r.node, yieldForStop, reason); err != nil {
			return err
		}
	}
	return nil
}

type RerunResult struct {
	Task           string           `json:"task"`
	State          string           `json:"state"`
	Ordinal        int              `json:"ordinal"`
	Unblocked      []string         `json:"unblocked"`
	FromCheckpoint *RerunCheckpoint `json:"from_checkpoint,omitempty"`
	SourceSnapshot string           `json:"source_snapshot,omitempty"`
	Paused         []TaskGate       `json:"paused,omitempty"`
}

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

func abandonPlannedDecisionsTx(ctx context.Context, tx *sql.Tx, taskScopeID string) error {
	_, err := tx.ExecContext(ctx, `UPDATE orchestration_decisions SET state='abandoned' WHERE task_scope_id=$1 AND state='planned'`, taskScopeID)
	return err
}

func (s *Store) CancelTask(ctx context.Context, project, name, actor string, dryRun bool) (CancelResult, error) {
	return s.cancelTask(ctx, project, name, actor, dryRun, nil)
}

var errCancelNotDue = errors.New("the task is no longer to cancel")

func (s *Store) cancelTask(ctx context.Context, project, name, actor string, dryRun bool, due func(context.Context, *sql.Tx) (bool, error)) (CancelResult, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return CancelResult{}, err
	}
	defer tx.Rollback()
	if due != nil {
		ok, err := due(ctx, tx)
		if err != nil {
			return CancelResult{}, err
		}
		if !ok {
			return CancelResult{}, errCancelNotDue
		}
	}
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
	_, persistent, err := persistentTaskOfScopeTx(ctx, tx, task.scopeID)
	if err != nil {
		return CancelResult{}, err
	}
	for _, e := range live {
		if e.started && !persistent {
			return CancelResult{}, taskConflict{fmt.Sprintf("execution %s of %s/%s/%s is running (%s); pause the task first, or end it with task pause --force", e.id, task.project, task.queue, task.name, e.state)}
		}
	}
	if dryRun {
		for _, e := range live {
			if e.started {
				out.Stopping = append(out.Stopping, e.id)
			} else {
				out.Withdrawn = append(out.Withdrawn, e.id)
			}
		}
		return out, nil
	}
	for _, e := range live {
		if e.started {
			if err := stopPersistentExecutionTx(ctx, tx, e.id, "task "+task.project+"/"+task.name+" cancelled by "+actor); err != nil {
				return CancelResult{}, fmt.Errorf("stop %s: %w", e.id, err)
			}
			out.Stopping = append(out.Stopping, e.id)
			continue
		}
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
	result := map[string]any{"reason": "cancelled", "actor": actor, "withdrawn": out.Withdrawn}
	event := map[string]any{"task": name, "actor": actor, "withdrawn": out.Withdrawn}
	if len(out.Stopping) > 0 {
		result["stopping"], event["stopping"] = out.Stopping, out.Stopping
	}
	if err = updateTaskState(ctx, tx, task.scopeID, "cancelled", result); err != nil {
		return CancelResult{}, err
	}
	if err = appendCoordinationEventTx(ctx, tx, "task_cancelled", &task.projectID, "task", task.scopeID, nil, event); err != nil {
		return CancelResult{}, err
	}
	return out, tx.Commit()
}

func (s *Store) RerunTask(ctx context.Context, project, name, actor, requestID string) (RerunResult, error) {
	return s.RerunTaskWith(ctx, project, name, actor, requestID, RerunOptions{})
}

type RerunOptions struct {
	FromCheckpoint string
	Source         string
}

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
	if err = projectRemovingTx(ctx, tx, project); err != nil {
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
		if strings.TrimSpace(opts.FromCheckpoint) == "" {
			return RerunResult{}, taskConflict{fmt.Sprintf("task %s succeeded; it is continued from a checkpoint it published (--from-checkpoint), not run again", name)}
		}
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
		if cp.droppedAt.Valid {
			return RerunResult{}, taskConflict{fmt.Sprintf("checkpoint %s of task %s was dropped at %s (%s); a task goes on only from a checkpoint it keeps", commandID, name, cp.droppedAt.String, cp.dropReason.String)}
		}
		checkpoint = &RerunCheckpoint{CommandID: cp.commandID, ContinuationRef: cp.ref, Node: cp.node}
	}
	if err = openPersistentTaskGateTx(ctx, tx, task.scopeID, actor); err != nil {
		return RerunResult{}, err
	}
	ordinal, err := markTaskRerunTx(ctx, tx, task.scopeID, requestID, actor, checkpoint, snapshot)
	if err != nil {
		return RerunResult{}, err
	}
	out := RerunResult{Task: name, State: "pending", Ordinal: ordinal, Unblocked: []string{}, FromCheckpoint: checkpoint, SourceSnapshot: snapshot}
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

func markTaskRerunTx(ctx context.Context, tx *sql.Tx, taskScopeID, requestID, actor string, checkpoint *RerunCheckpoint, snapshot string) (int, error) {
	var ordinal int
	if err := tx.QueryRowContext(ctx, `SELECT GREATEST(COALESCE((SELECT MAX(execution_ordinal)+1 FROM orchestration_decisions WHERE task_scope_id=$1),0),COALESCE((SELECT MAX(execution_ordinal)+1 FROM orchestration_task_reruns WHERE task_scope_id=$1),0))`, taskScopeID).Scan(&ordinal); err != nil {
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
	var first sql.NullString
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
		if _, err = tx.ExecContext(ctx, `INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at,fanned_from) VALUES($1,$2,$3,$4,$5,'checkpoint','operator_checkpoint',$6,'pending',$7,$8,$9)`, commandID, t.executionID, t.attemptID, t.leaseID, t.epoch, reason, stamp, stamp, first); err != nil {
			return CheckpointResult{}, err
		}
		if !first.Valid {
			first = sql.NullString{String: commandID, Valid: true}
		}
		if err = appendCoordinationEventTx(ctx, tx, "checkpoint_requested", &task.projectID, "command", commandID, &t.epoch, map[string]any{"execution_id": t.executionID, "attempt_id": t.attemptID, "lease_id": t.leaseID, "task": name, "actor": actor}); err != nil {
			return CheckpointResult{}, err
		}
		out.Commands = append(out.Commands, commandID)
	}
	return out, tx.Commit()
}

func (s *Store) GetCommand(ctx context.Context, commandID string) (Command, error) {
	var c Command
	var payload string
	err := s.db.QueryRowContext(ctx, `SELECT id,execution_id,attempt_id,kind,origin,reason,state,delivery_count,created_at,payload_json FROM commands WHERE id=$1`, commandID).Scan(&c.ID, &c.ExecutionID, &c.AttemptID, &c.Kind, &c.Origin, &c.Reason, &c.State, &c.DeliveryCount, &c.CreatedAt, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return Command{}, ErrNotFound
	}
	if err != nil {
		return c, err
	}
	c.Payload = json.RawMessage(payload)
	if c.State == "checkpointed" {
		if c.Snapshot, c.InSnapshotOf, err = s.checkpointSnapshot(ctx, c.ID); err != nil {
			return c, err
		}
		err = s.db.QueryRowContext(ctx, `SELECT exited_at IS NOT NULL OR state IN('exited','quiesced','lost') FROM attempts WHERE id=$1`, c.AttemptID).Scan(&c.AttemptEnded)
		if errors.Is(err, sql.ErrNoRows) {
			err = nil
		}
	}
	return c, err
}

func (s *Store) checkpointSnapshot(ctx context.Context, commandID string) (*CheckpointSnap, *CheckpointSnap, error) {
	var own, later CheckpointSnap
	var files sql.NullInt64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(d.id,''),COALESCE(d.name,''),COALESCE(d.state,''),d.files,d.dropped_at IS NOT NULL,COALESCE(d.pack_problem,''),
			COALESCE(l.checkpoint_command_id,''),COALESCE(l.id,''),COALESCE(l.name,''),COALESCE(l.state,'')
		FROM commands c
		LEFT JOIN LATERAL (SELECT d.id,d.name,d.state,d.files,d.dropped_at,d.pack_problem FROM data_objects d WHERE d.kind='run-snapshot' AND d.checkpoint_command_id=c.id ORDER BY d.created_at,d.id LIMIT 1) d ON TRUE
		LEFT JOIN LATERAL (SELECT l.checkpoint_command_id,l.id,l.name,l.state FROM data_objects l JOIN commands later ON later.id=l.checkpoint_command_id
			WHERE l.kind='run-snapshot' AND later.attempt_id=c.attempt_id AND later.id<>c.id AND later.updated_at::timestamptz>c.updated_at::timestamptz
			AND (l.snapshot_since IS NULL OR l.snapshot_since::timestamptz<c.updated_at::timestamptz)
			ORDER BY l.created_at,l.id LIMIT 1) l ON d.id IS NULL
		WHERE c.id=$1`, commandID).Scan(&own.ObjectID, &own.Name, &own.State, &files, &own.Dropped, &own.Problem, &later.CommandID, &later.ObjectID, &later.Name, &later.State)
	if files.Valid {
		own.Files = &files.Int64
	}
	switch {
	case err != nil:
		return nil, nil, err
	case own.ObjectID != "":
		own.CommandID = commandID
		return &own, nil, nil
	case later.ObjectID != "":
		return nil, &later, nil
	}
	return nil, nil, nil
}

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
	var project, sourceName, prunedAt sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT project,source_name,pruned_at FROM source_snapshots WHERE id=$1`, source).Scan(&project, &sourceName, &prunedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return "", taskConflict{fmt.Sprintf("snapshot %s is not one the daemon keeps", source)}
	}
	if err != nil {
		return "", err
	}
	if prunedAt.Valid {
		return "", taskConflict{fmt.Sprintf("snapshot %s was removed at %s, as nothing used it for %d days: send the code again (kairo project apply) and rerun with --source current", source, prunedAt.String, int(SourceRetention.Hours()/24))}
	}
	if project.Valid && project.String != task.project || sourceName.Valid && sourceName.String != template.Source {
		return "", taskConflict{fmt.Sprintf("snapshot %s is of %s source %q, not of %s source %q", source, project.String, sourceName.String, task.project, template.Source)}
	}
	return source, nil
}

func rerunNodeTx(ctx context.Context, tx *sql.Tx, taskScopeID string, ordinal int) (string, error) {
	var node sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT node_id FROM orchestration_task_reruns WHERE task_scope_id=$1 AND execution_ordinal=$2`, taskScopeID, ordinal).Scan(&node)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return node.String, err
}
