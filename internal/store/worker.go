package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"kairo/internal/id"
)

// workerState says what a worker of an attempt may do: live, its attempt
// running (or quiescing) on an active (or releasing) lease; or pending, its
// executor having started the process but not yet recorded it as running
// (the attempt authorized, its lease prepared). A worker that calls at once
// (a server polling for commands, a rank registering) lands in that gap of
// a few hundred milliseconds: it is answered as live, with no command (none
// is issued to an attempt not yet running), not as fenced.
func workerState(attemptState, leaseState string) (live, pending bool) {
	live = (attemptState == "running" || attemptState == "quiescing") && (leaseState == "active" || leaseState == "releasing")
	pending = attemptState == "authorized" && leaseState == "prepared"
	return live, pending
}

func (s *Store) Heartbeat(ctx context.Context, attemptID, leaseID string, epoch int64, progress json.RawMessage) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = validateEpochTx(ctx, tx, attemptID, leaseID, epoch); err != nil {
		return err
	}
	if len(progress) == 0 {
		progress = json.RawMessage(`{}`)
	}
	if !json.Valid(progress) {
		return errors.New("progress must be valid JSON")
	}
	var attemptState, leaseState string
	if err = tx.QueryRowContext(ctx, `SELECT a.state,l.state FROM attempts a JOIN leases l ON l.id=$1 AND l.attempt_id=a.id WHERE a.id=$2`, leaseID, attemptID).Scan(&attemptState, &leaseState); err != nil {
		return err
	}
	if live, pending := workerState(attemptState, leaseState); !live && !pending {
		return ErrStaleEpoch
	}
	t := now()
	res, err := tx.ExecContext(ctx, `UPDATE attempts SET last_heartbeat_at=$1,progress_json=$2 WHERE id=$3 AND state IN('authorized','running','quiescing')`, t, string(progress), attemptID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrStaleEpoch
	}
	// the progress history is a record of the run, not its liveness: one
	// not kept leaves the heartbeat taken (a savepoint undoes it alone)
	if _, err = tx.ExecContext(ctx, `SAVEPOINT progress_history`); err != nil {
		return err
	}
	if err = recordProgressTx(ctx, tx, attemptID, t, progress); err != nil {
		if _, undo := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT progress_history`); undo != nil {
			return errors.Join(err, undo)
		}
	}
	return tx.Commit()
}

func (s *Store) RegisterProcess(ctx context.Context, attemptID, leaseID string, epoch int64, rank, pid int, identity string) error {
	if rank < 0 || pid <= 0 || identity == "" {
		return errors.New("worker rank, PID, and process identity are required")
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = validateEpochTx(ctx, tx, attemptID, leaseID, epoch); err != nil {
		return err
	}
	var attemptState, leaseState string
	if err = tx.QueryRowContext(ctx, `SELECT a.state,l.state FROM attempts a JOIN leases l ON l.id=$1 AND l.attempt_id=a.id WHERE a.id=$2`, leaseID, attemptID).Scan(&attemptState, &leaseState); err != nil {
		return err
	}
	if live, pending := workerState(attemptState, leaseState); !live && !pending {
		return ErrStaleEpoch
	}
	var registeredPID int
	var registeredIdentity string
	var registeredExited sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT pid,process_identity,exited_at FROM attempt_processes WHERE attempt_id=$1 AND role='worker' AND rank=$2`, attemptID, rank).Scan(&registeredPID, &registeredIdentity, &registeredExited)
	if err == nil && (registeredPID != pid || registeredIdentity != identity || registeredExited.Valid) {
		return errors.New("worker rank is already bound to a different or exited process identity")
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	t := now()
	_, err = tx.ExecContext(ctx, `INSERT INTO attempt_processes(attempt_id,role,namespace,rank,pid,process_identity,registered_at,last_seen_at)
	 VALUES($1,'worker','executor',$2,$3,$4,$5,$6)
	 ON CONFLICT(attempt_id,role,rank) DO UPDATE SET last_seen_at=excluded.last_seen_at`, attemptID, rank, pid, identity, t, t)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// RequestCheckpoint is a worker asking for a checkpoint of its own attempt
// (POST /api/worker/checkpoints; the SDK's checkpoint_now): a checkpoint
// command of origin worker, delivered in the answer, which the worker
// handles at once as any checkpoint command (AckCommand: with its streams'
// positions, published, the attempt carrying on). A run that ran to its end
// publishes its last state so, to be continued from it (task rerun
// --from-checkpoint, issue #49). An attempt with a checkpoint command in
// flight gets that one again. Only a running attempt of a checkpointable
// execution asks: a quiescing one is stopping, a suspend checkpointed.
func (s *Store) RequestCheckpoint(ctx context.Context, attemptID, leaseID string, epoch int64, reason string) (Command, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return Command{}, err
	}
	defer tx.Rollback()
	if err = validateEpochTx(ctx, tx, attemptID, leaseID, epoch); err != nil {
		return Command{}, err
	}
	var attemptState, leaseState, executionID, projectID string
	var checkpointable bool
	if err = tx.QueryRowContext(ctx, `SELECT a.state,l.state,e.id,e.project_scope_id,e.checkpointable FROM attempts a JOIN leases l ON l.id=$1 AND l.attempt_id=a.id
		JOIN execution_requests e ON e.id=a.execution_id WHERE a.id=$2`, leaseID, attemptID).Scan(&attemptState, &leaseState, &executionID, &projectID, &checkpointable); err != nil {
		return Command{}, err
	}
	if live, pending := workerState(attemptState, leaseState); !live && !pending {
		return Command{}, ErrStaleEpoch
	}
	if attemptState != "running" || leaseState != "active" {
		return Command{}, taskConflict{fmt.Sprintf("attempt %s is %s (lease %s): only a running attempt asks for a checkpoint", attemptID, attemptState, leaseState)}
	}
	if !checkpointable {
		return Command{}, taskConflict{fmt.Sprintf("execution %s is not checkpointable", executionID)}
	}
	var c Command
	var payload string
	err = tx.QueryRowContext(ctx, `SELECT id,execution_id,attempt_id,kind,origin,reason,state,delivery_count,created_at,payload_json FROM commands
		WHERE attempt_id=$1 AND kind='checkpoint' AND state IN('pending','accepted','checkpointing') ORDER BY created_at,id LIMIT 1`, attemptID).
		Scan(&c.ID, &c.ExecutionID, &c.AttemptID, &c.Kind, &c.Origin, &c.Reason, &c.State, &c.DeliveryCount, &c.CreatedAt, &payload)
	t := now()
	switch {
	case err == nil:
		c.Payload = json.RawMessage(payload)
	case errors.Is(err, sql.ErrNoRows):
		reason = strings.TrimSpace(reason)
		if reason == "" {
			reason = "requested by the worker"
		}
		if len(reason) > 512 {
			reason = reason[:512]
		}
		c = Command{ID: id.New("cmd"), ExecutionID: executionID, AttemptID: attemptID, Kind: "checkpoint", Origin: "worker", Reason: reason, State: "pending", CreatedAt: t, Payload: json.RawMessage(`{}`)}
		if _, err = tx.ExecContext(ctx, `INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'checkpoint','worker',$6,'pending',$7,$8)`,
			c.ID, executionID, attemptID, leaseID, epoch, reason, t, t); err != nil {
			return Command{}, err
		}
		if err = appendCoordinationEventTx(ctx, tx, "checkpoint_requested", &projectID, "command", c.ID, &epoch, map[string]any{"execution_id": executionID, "attempt_id": attemptID, "lease_id": leaseID, "actor": "worker", "origin": "worker"}); err != nil {
			return Command{}, err
		}
	default:
		return Command{}, err
	}
	// delivered in the answer, as by a poll
	c.DeliveryCount++
	if _, err = tx.ExecContext(ctx, `UPDATE commands SET delivery_count=delivery_count+1,updated_at=$1 WHERE id=$2`, t, c.ID); err != nil {
		return Command{}, err
	}
	if n := c.DeliveryCount; n <= deliveryHistory || n%deliveryHistoryEvery == 0 {
		if _, err = tx.ExecContext(ctx, `INSERT INTO command_deliveries(command_id,attempt_id,coordination_epoch,delivered_at) VALUES($1,$2,$3,$4)`, c.ID, attemptID, epoch, t); err != nil {
			return Command{}, err
		}
	}
	return c, tx.Commit()
}

// deliveryHistory is how many deliveries of a command are each recorded in
// command_deliveries; after that one in deliveryHistoryEvery is. A worker polls
// about once a second, so a command it never acknowledges (an SDK that skips
// its kind) would otherwise add a row a second for the attempt's lifetime.
// delivery_count keeps the exact number.
const (
	deliveryHistory      = 10
	deliveryHistoryEvery = 100
)

func (s *Store) PollCommands(ctx context.Context, attemptID, leaseID string, epoch int64) ([]Command, error) {
	// Nearly every poll finds nothing: answer it from a read, which neither
	// takes the decision lock nor waits for it.
	pending, err := s.hasPollableCommands(ctx, attemptID, leaseID, epoch)
	if err != nil || !pending {
		return nil, err
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err = validateEpochTx(ctx, tx, attemptID, leaseID, epoch); err != nil {
		return nil, err
	}
	var attemptState, leaseState string
	if err = tx.QueryRowContext(ctx, `SELECT a.state,l.state FROM attempts a JOIN leases l ON l.id=$1 AND l.attempt_id=a.id WHERE a.id=$2`, leaseID, attemptID).Scan(&attemptState, &leaseState); err != nil {
		return nil, err
	}
	live, pending := workerState(attemptState, leaseState)
	if pending {
		return nil, nil
	}
	if !live {
		return nil, ErrStaleEpoch
	}
	rows, err := tx.QueryContext(ctx, `SELECT id,execution_id,attempt_id,kind,origin,reason,state,delivery_count,created_at,payload_json
	 FROM commands WHERE attempt_id=$1 AND state IN('pending','accepted','checkpointing') ORDER BY created_at,id`, attemptID)
	if err != nil {
		return nil, err
	}
	var commands []Command
	for rows.Next() {
		var command Command
		var payload string
		if err = rows.Scan(&command.ID, &command.ExecutionID, &command.AttemptID, &command.Kind, &command.Origin, &command.Reason, &command.State, &command.DeliveryCount, &command.CreatedAt, &payload); err != nil {
			rows.Close()
			return nil, err
		}
		command.Payload = json.RawMessage(payload)
		commands = append(commands, command)
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	t := now()
	for i := range commands {
		commands[i].DeliveryCount++
		if _, err = tx.ExecContext(ctx, `UPDATE commands SET delivery_count=delivery_count+1,updated_at=$1 WHERE id=$2`, t, commands[i].ID); err != nil {
			return nil, err
		}
		if n := commands[i].DeliveryCount; n <= deliveryHistory || n%deliveryHistoryEvery == 0 {
			if _, err = tx.ExecContext(ctx, `INSERT INTO command_deliveries(command_id,attempt_id,coordination_epoch,delivered_at) VALUES($1,$2,$3,$4)`, commands[i].ID, attemptID, epoch, t); err != nil {
				return nil, err
			}
		}
	}
	return commands, tx.Commit()
}

// hasPollableCommands is PollCommands' check, in a read: whether the attempt
// (current at this epoch, running or quiescing) has a command to deliver.
func (s *Store) hasPollableCommands(ctx context.Context, attemptID, leaseID string, epoch int64) (bool, error) {
	tx, err := s.beginRead(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err = validateEpochTx(ctx, tx, attemptID, leaseID, epoch); err != nil {
		return false, err
	}
	var attemptState, leaseState string
	if err = tx.QueryRowContext(ctx, `SELECT a.state,l.state FROM attempts a JOIN leases l ON l.id=$1 AND l.attempt_id=a.id WHERE a.id=$2`, leaseID, attemptID).Scan(&attemptState, &leaseState); err != nil {
		return false, err
	}
	live, starting := workerState(attemptState, leaseState)
	if starting {
		return false, nil
	}
	if !live {
		return false, ErrStaleEpoch
	}
	var pending bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM commands WHERE attempt_id=$1 AND state IN('pending','accepted','checkpointing'))`, attemptID).Scan(&pending)
	return pending, err
}

func (s *Store) AckCommand(ctx context.Context, attemptID, leaseID string, epoch int64, commandID, phase string, payload json.RawMessage) error {
	if _, ok := ackState(phase); !ok {
		return errors.New("invalid command acknowledgement phase")
	}
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	if !json.Valid(payload) {
		return errors.New("command acknowledgement payload must be valid JSON")
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = validateEpochTx(ctx, tx, attemptID, leaseID, epoch); err != nil {
		return err
	}
	var executionID, kind, state string
	if err = tx.QueryRowContext(ctx, `SELECT execution_id,kind,state FROM commands WHERE id=$1 AND attempt_id=$2 AND lease_id=$3 AND coordination_epoch=$4`, commandID, attemptID, leaseID, epoch).Scan(&executionID, &kind, &state); errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	if phase == "checkpointed" {
		// a checkpoint of an execution reading streams says where each of
		// their ranks stood, or it is no checkpoint to go on from
		if err := checkStreamPositionsTx(ctx, tx, executionID, payload); err != nil {
			return err
		}
	}
	t := now()
	if _, err = tx.ExecContext(ctx, `INSERT INTO command_acks(command_id,attempt_id,coordination_epoch,phase,payload_json,created_at) VALUES($1,$2,$3,$4,$5,$6)`, commandID, attemptID, epoch, phase, string(payload), t); err != nil {
		return err
	}
	advance := false
	if state != "rejected" {
		if phase == "rejected" {
			advance = state != "checkpointed"
		} else {
			advance = commandStateRank(phase) > commandStateRank(state)
		}
	}
	if advance {
		if _, err = tx.ExecContext(ctx, `UPDATE commands SET state=$1,payload_json=$2,updated_at=$3 WHERE id=$4`, phase, string(payload), t, commandID); err != nil {
			return err
		}
	}
	if kind == "checkpoint" {
		// The attempt carries on: neither it nor its lease moves, and the
		// checkpoint is not its continuation.
		if phase == "checkpointed" && advance {
			var body struct {
				ContinuationRef string `json:"continuation_ref"`
			}
			if err = json.Unmarshal(payload, &body); err != nil || body.ContinuationRef == "" {
				return errors.New("checkpointed acknowledgement requires continuation_ref")
			}
			projectID, projectErr := executionProjectIDTx(ctx, tx, executionID)
			if projectErr != nil {
				return projectErr
			}
			if err = appendCoordinationEventTx(ctx, tx, "checkpoint_saved", &projectID, "attempt", attemptID, &epoch, map[string]any{"execution_id": executionID, "attempt_id": attemptID, "lease_id": leaseID, "command_id": commandID, "checkpoint_ref": body.ContinuationRef}); err != nil {
				return err
			}
		}
		return tx.Commit()
	}
	if phase == "rejected" && advance {
		result, updateErr := tx.ExecContext(ctx, `UPDATE attempts SET state='running' WHERE id=$1 AND state='quiescing'`, attemptID)
		if updateErr != nil {
			return updateErr
		}
		restored, _ := result.RowsAffected()
		if restored == 1 {
			if _, err = tx.ExecContext(ctx, `UPDATE leases SET state='active',releasing_at=NULL WHERE id=$1 AND state='releasing'`, leaseID); err != nil {
				return err
			}
		}
		if _, err = tx.ExecContext(ctx, `UPDATE pause_targets SET state='blocked',blocker_reason='checkpoint_rejected',updated_at=$1 WHERE command_id=$2 AND state!='quiesced'`, t, commandID); err != nil {
			return err
		}
	}
	if (phase == "accepted" || phase == "checkpointing") && state != "checkpointed" && state != "rejected" {
		if _, err = tx.ExecContext(ctx, `UPDATE attempts SET state='quiescing' WHERE id=$1 AND state='running'`, attemptID); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE leases SET state='releasing',releasing_at=COALESCE(releasing_at,$1) WHERE id=$2 AND state='active'`, t, leaseID); err != nil {
			return err
		}
	}
	if phase == "checkpointed" && advance {
		var body struct {
			ContinuationRef string `json:"continuation_ref"`
		}
		if err = json.Unmarshal(payload, &body); err != nil || body.ContinuationRef == "" {
			return errors.New("checkpointed acknowledgement requires continuation_ref")
		}
		if _, err = tx.ExecContext(ctx, `UPDATE attempts SET state=CASE WHEN state IN('running','quiescing') THEN 'quiescing' ELSE state END,checkpointed_at=$1,continuation_ref=$2 WHERE id=$3`, t, body.ContinuationRef, attemptID); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE leases SET state='releasing',releasing_at=COALESCE(releasing_at,$1) WHERE id=$2 AND state='active'`, t, leaseID); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE pause_targets SET state='quiescing',updated_at=$1 WHERE command_id=$2 AND state!='quiesced'`, t, commandID); err != nil {
			return err
		}
		projectID, projectErr := executionProjectIDTx(ctx, tx, executionID)
		if projectErr != nil {
			return projectErr
		}
		if err = appendCoordinationEventTx(ctx, tx, "checkpoint_published", &projectID, "attempt", attemptID, &epoch, map[string]any{"execution_id": executionID, "attempt_id": attemptID, "lease_id": leaseID, "command_id": commandID, "continuation_ref": body.ContinuationRef}); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) EnqueueSuspend(ctx context.Context, attemptID, origin, reason string) (string, error) {
	if origin != "scope_pause" && origin != "priority_preemption" && origin != "node_quarantine" && origin != ClaimOwnerUse && origin != OriginMemoryPressure {
		return "", errors.New("invalid suspend origin")
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var executionID, leaseID, attemptState, leaseState string
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT a.execution_id,l.id,a.coordination_epoch,a.state,l.state FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.id=$1`, attemptID).Scan(&executionID, &leaseID, &epoch, &attemptState, &leaseState); errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	} else if err != nil {
		return "", err
	}
	if attemptState != "running" && attemptState != "quiescing" {
		return "", fmt.Errorf("attempt is not suspendable from state %s", attemptState)
	}
	if leaseState != "active" && leaseState != "releasing" {
		return "", fmt.Errorf("lease is not suspendable from state %s", leaseState)
	}
	var existing string
	if err = tx.QueryRowContext(ctx, `SELECT id FROM commands WHERE attempt_id=$1 AND kind='suspend' AND state!='rejected' LIMIT 1`, attemptID).Scan(&existing); err == nil {
		return existing, tx.Commit()
	} else if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	commandID, t := id.New("cmd"), now()
	if _, err = tx.ExecContext(ctx, `INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'suspend',$6,$7,'pending',$8,$9)`, commandID, executionID, attemptID, leaseID, epoch, origin, reason, t, t); err != nil {
		return "", err
	}
	projectID, err := executionProjectIDTx(ctx, tx, executionID)
	if err != nil {
		return "", err
	}
	if err = appendCoordinationEventTx(ctx, tx, "suspend_requested", &projectID, "command", commandID, &epoch, map[string]any{"execution_id": executionID, "attempt_id": attemptID, "lease_id": leaseID, "origin": origin, "reason": reason}); err != nil {
		return "", err
	}
	return commandID, tx.Commit()
}

func executionProjectIDTx(ctx context.Context, tx *sql.Tx, executionID string) (string, error) {
	var projectID string
	err := tx.QueryRowContext(ctx, `SELECT project_scope_id FROM execution_requests WHERE id=$1`, executionID).Scan(&projectID)
	return projectID, err
}

// RecordTerminal stores raw process termination and deliberately does not
// classify success, failure, or retryability. Process absence is finalized
// separately by FinalizeQuiescence.
func (s *Store) RecordTerminal(ctx context.Context, attemptID, leaseID string, epoch int64, exitCode int, exitSignal string) error {
	// A run that ended changes the run history estimates are made from.
	defer s.runs.invalidate()
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = validateEpochTx(ctx, tx, attemptID, leaseID, epoch); err != nil {
		return err
	}
	var executionID, state string
	if err = tx.QueryRowContext(ctx, `SELECT execution_id,state FROM attempts WHERE id=$1`, attemptID).Scan(&executionID, &state); err != nil {
		return err
	}
	if state == "quiesced" || state == "exited" {
		return tx.Commit()
	}
	if state == "lost" {
		return errors.New("lost attempt requires reconciliation")
	}
	t := now()
	if _, err = tx.ExecContext(ctx, `UPDATE attempts SET state='exited',exit_code=$1,exit_signal=$2,exited_at=$3 WHERE id=$4`, exitCode, nullable(exitSignal), t, attemptID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE attempt_processes SET exited_at=$1,last_seen_at=$2 WHERE attempt_id=$3 AND role='launcher' AND exited_at IS NULL`, t, t, attemptID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE leases SET state='releasing',releasing_at=COALESCE(releasing_at,$1) WHERE id=$2 AND state IN('prepared','active')`, t, leaseID); err != nil {
		return err
	}
	// An exit recorded after a force stop was requested is that force stop's
	// doing (or at least superseded by it): the execution ends force_stopped.
	cause := "process_exit"
	var forced int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM force_stops WHERE execution_id=$1 AND state IN('pending','signalled','terminated')`, executionID).Scan(&forced); err != nil {
		return err
	}
	if forced > 0 {
		cause = "force_stopped"
	}
	if _, err = tx.ExecContext(ctx, `UPDATE execution_requests SET state='terminal',terminal_cause=$1,terminal_at=$2 WHERE id=$3 AND state IN('authorized','started')`, cause, t, executionID); err != nil {
		return err
	}
	projectID, err := executionProjectIDTx(ctx, tx, executionID)
	if err != nil {
		return err
	}
	if err = appendCoordinationEventTx(ctx, tx, "execution_terminal", &projectID, "execution", executionID, &epoch, map[string]any{"attempt_id": attemptID, "exit_code": exitCode, "exit_signal": exitSignal, "terminal_cause": cause}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) SetAttemptLogPaths(ctx context.Context, attemptID string, epoch int64, stdoutPath, stderrPath string) error {
	res, err := s.exec(ctx, `UPDATE attempts SET stdout_path=$1,stderr_path=$2 WHERE id=$3 AND coordination_epoch=$4`, stdoutPath, stderrPath, attemptID, epoch)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrStaleEpoch
	}
	return nil
}

type QuiescenceCandidate struct {
	Attempt   Attempt
	Lease     Lease
	Processes []AttemptProcess
	Resources []ResourceInstance
}

func (s *Store) ListQuiescenceCandidates(ctx context.Context, executorID string) ([]QuiescenceCandidate, error) {
	// Every executor (in-process or a node agent of any version) asks this on
	// each tick, which makes it the liveness signal force stop reports use.
	if err := s.touchExecutor(ctx, executorID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT a.id,a.execution_id,a.state,a.executor_id,a.coordination_epoch,a.pid,a.process_identity,a.exit_code,a.exit_signal,a.continuation_ref,a.progress_json,a.started_at,a.last_heartbeat_at,a.checkpointed_at,a.exited_at,a.quiesced_at,
	 l.id,l.execution_id,l.attempt_id,l.executor_id,l.coordination_epoch,l.state,l.created_at,l.expires_at
	 FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.executor_id=$1 AND a.state='exited' AND l.state='releasing' ORDER BY a.exited_at`, executorID)
	if err != nil {
		return nil, err
	}
	var out []QuiescenceCandidate
	for rows.Next() {
		var c QuiescenceCandidate
		var progress sql.NullString
		if err = rows.Scan(&c.Attempt.ID, &c.Attempt.ExecutionID, &c.Attempt.State, &c.Attempt.ExecutorID, &c.Attempt.CoordinationEpoch, &c.Attempt.PID, &c.Attempt.ProcessIdentity, &c.Attempt.ExitCode, &c.Attempt.ExitSignal, &c.Attempt.ContinuationRef, &progress, &c.Attempt.StartedAt, &c.Attempt.LastHeartbeatAt, &c.Attempt.CheckpointedAt, &c.Attempt.ExitedAt, &c.Attempt.QuiescedAt,
			&c.Lease.ID, &c.Lease.ExecutionID, &c.Lease.AttemptID, &c.Lease.ExecutorID, &c.Lease.CoordinationEpoch, &c.Lease.State, &c.Lease.CreatedAt, &c.Lease.ExpiresAt); err != nil {
			rows.Close()
			return nil, err
		}
		if progress.Valid {
			c.Attempt.Progress = json.RawMessage(progress.String)
		}
		out = append(out, c)
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	for i := range out {
		out[i].Processes, err = s.ListAttemptProcesses(ctx, out[i].Attempt.ID, true)
		if err != nil {
			return nil, err
		}
		out[i].Resources, err = s.listLeaseResources(ctx, out[i].Lease.ID)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Store) ListAttemptProcesses(ctx context.Context, attemptID string, liveOnly bool) ([]AttemptProcess, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT attempt_id,role,namespace,rank,pid,process_identity,registered_at,last_seen_at,exited_at FROM attempt_processes WHERE attempt_id=$1 AND (NOT $2::boolean OR exited_at IS NULL) ORDER BY role,rank`, attemptID, liveOnly)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AttemptProcess
	for rows.Next() {
		var process AttemptProcess
		if err = rows.Scan(&process.AttemptID, &process.Role, &process.Namespace, &process.Rank, &process.PID, &process.ProcessIdentity, &process.RegisteredAt, &process.LastSeenAt, &process.ExitedAt); err != nil {
			return nil, err
		}
		out = append(out, process)
	}
	return out, rows.Err()
}

func (s *Store) MarkAttemptProcessExited(ctx context.Context, attemptID, role string, rank int, identity string) error {
	res, err := s.exec(ctx, `UPDATE attempt_processes SET exited_at=$1,last_seen_at=$2 WHERE attempt_id=$3 AND role=$4 AND rank=$5 AND process_identity=$6 AND exited_at IS NULL`, now(), now(), attemptID, role, rank, identity)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		var exited sql.NullString
		if scanErr := s.db.QueryRowContext(ctx, `SELECT exited_at FROM attempt_processes WHERE attempt_id=$1 AND role=$2 AND rank=$3 AND process_identity=$4`, attemptID, role, rank, identity).Scan(&exited); scanErr != nil || !exited.Valid {
			return ErrNotFound
		}
	}
	return nil
}

func (s *Store) listLeaseResources(ctx context.Context, leaseID string) ([]ResourceInstance, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.id,r.node_id,r.provider_id,r.kind,r.stable_identity,r.binding_json,r.attributes_json,r.admin_state,r.quarantine_reason
	 FROM lease_items li JOIN resource_instances r ON r.id=li.resource_id WHERE li.lease_id=$1 AND li.resource_id IS NOT NULL ORDER BY r.id`, leaseID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ResourceInstance
	for rows.Next() {
		var resource ResourceInstance
		var binding, attributes string
		if err = rows.Scan(&resource.ID, &resource.NodeID, &resource.ProviderID, &resource.Kind, &resource.StableIdentity, &binding, &attributes, &resource.AdminState, &resource.QuarantineReason); err != nil {
			return nil, err
		}
		resource.Binding = json.RawMessage(binding)
		resource.Attributes = json.RawMessage(attributes)
		out = append(out, resource)
	}
	return out, rows.Err()
}

func (s *Store) FinalizeQuiescence(ctx context.Context, attemptID, leaseID string, epoch int64) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = validateEpochTx(ctx, tx, attemptID, leaseID, epoch); err != nil {
		return err
	}
	var executionID, attemptState, leaseState string
	if err = tx.QueryRowContext(ctx, `SELECT a.execution_id,a.state,l.state FROM attempts a JOIN leases l ON l.id=$1 AND l.attempt_id=a.id WHERE a.id=$2`, leaseID, attemptID).Scan(&executionID, &attemptState, &leaseState); err != nil {
		return err
	}
	if attemptState == "quiesced" && leaseState == "released" {
		return tx.Commit()
	}
	if attemptState != "exited" || leaseState != "releasing" {
		return fmt.Errorf("attempt/lease not ready for quiescence: %s/%s", attemptState, leaseState)
	}
	var live int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM attempt_processes WHERE attempt_id=$1 AND exited_at IS NULL`, attemptID).Scan(&live); err != nil {
		return err
	}
	if live != 0 {
		return fmt.Errorf("attempt still has %d live registered processes", live)
	}
	// Exclusive GPU ownership is not released back to scheduling while reality
	// is stale or a claim forbidden by the execution's admission policy remains.
	// In particular, an unattributed claim that was explicitly allowed at
	// admission must not make lease release impossible on a desktop GPU.
	var unsafe int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM lease_items li
	 LEFT JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=li.resource_id ORDER BY id DESC LIMIT 1)
	 WHERE li.lease_id=$1 AND li.kind='gpu' AND li.resource_id IS NOT NULL AND
	 (o.id IS NULL OR (o.valid_until)::timestamptz<=($2)::timestamptz
	 OR (o.observed_at)::timestamptz<=((SELECT exited_at FROM attempts WHERE id=$3))::timestamptz
	 OR EXISTS(SELECT 1 FROM attempt_processes ap WHERE ap.attempt_id=$4 AND (o.observed_at)::timestamptz<=(ap.exited_at)::timestamptz)
	 OR EXISTS(SELECT 1 FROM external_claims c WHERE c.resource_id IN `+sameDevice("li.resource_id")+` AND c.cleared_at IS NULL
	   AND (c.claim_kind='external_process' OR c.claim_kind='unattributed_activity' AND COALESCE(
	     (SELECT rr.policy_json::jsonb->>'on_unattributed_activity' FROM resource_requests rr
	      JOIN leases policy_lease ON policy_lease.execution_id=rr.execution_id
	      WHERE policy_lease.id=li.lease_id AND rr.request_type='exclusive' AND rr.kind=li.kind LIMIT 1),
	     'wait')!='allow'))
	 )`, leaseID, now(), attemptID, attemptID).Scan(&unsafe); err != nil {
		return err
	}
	if unsafe != 0 {
		return errors.New("leased GPU still lacks a fresh observation allowed by its conflict policy")
	}
	t := now()
	if _, err = tx.ExecContext(ctx, `UPDATE attempts SET state='quiesced',quiesced_at=$1 WHERE id=$2 AND state='exited'`, t, attemptID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE leases SET state='released',released_at=$1 WHERE id=$2 AND state='releasing'`, t, leaseID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE pause_targets SET state='quiesced',updated_at=$1 WHERE execution_id=$2 AND attempt_id=$3`, t, executionID, attemptID); err != nil {
		return err
	}
	projectID, err := executionProjectIDTx(ctx, tx, executionID)
	if err != nil {
		return err
	}
	if err = appendCoordinationEventTx(ctx, tx, "attempt_quiesced", &projectID, "attempt", attemptID, &epoch, map[string]any{"execution_id": executionID, "lease_id": leaseID}); err != nil {
		return err
	}
	if err = appendCoordinationEventTx(ctx, tx, "lease_released", &projectID, "lease", leaseID, &epoch, map[string]any{"execution_id": executionID, "attempt_id": attemptID}); err != nil {
		return err
	}
	if err = clearReleasedLeaseSettingsTx(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkExecutorUnknown is ReregisterExecutor of an executor that adopts
// nothing: every lease it held goes stale.
func (s *Store) MarkExecutorUnknown(ctx context.Context, executorID string) (int, error) {
	n, _, err := s.ReregisterExecutor(ctx, executorID, nil)
	return n, err
}

// AdoptedAttempt is an attempt a restarted agent still runs: its launcher
// (the attempt's shim) alive with the pid and creation identity the attempt
// was activated with, or gone having written the attempt's exit.
type AdoptedAttempt struct {
	AttemptID       string `json:"attempt_id"`
	ExecutorID      string `json:"executor_id"`
	PID             int    `json:"pid"`
	ProcessIdentity string `json:"process_identity"`
}

// ReregisterExecutor settles what a (re)starting agent's executor held: an
// attempt in adopt, running or quiescing there with that pid and identity,
// stays as it is (event attempt_adopted) and is returned; every other
// attempt is lost and its lease stale, as are leases with no attempt yet
// (the agent cannot vouch for them).
func (s *Store) ReregisterExecutor(ctx context.Context, executorID string, adopt []AdoptedAttempt) (int, []string, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer tx.Rollback()
	n, adopted, err := reregisterExecutorTx(ctx, tx, executorID, adopt)
	if err != nil {
		return 0, nil, err
	}
	if err = tx.Commit(); err != nil {
		return 0, nil, err
	}
	return n, adopted, nil
}

// UndeclareExecutors disables the enabled executors of a node that its
// agent, registering, no longer declares (declared: those it does): its agent
// no longer runs them, so nothing is placed on them and they serve no store
// (executorInfo.serves) until an agent declares them again. Their live
// leases go stale as at a restart that adopts nothing (reregisterExecutorTx).
// Each is recorded (event executor_undeclared); the ids disabled are
// returned. The data work of the node's disabled executors (these, and any
// disabled before) goes to whoever serves their stores now
// (handOverRetiredDataTx).
func (s *Store) UndeclareExecutors(ctx context.Context, nodeID string, declared []string) ([]string, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	keep := map[string]bool{}
	for _, id := range declared {
		keep[id] = true
	}
	var gone []string
	err = eachRow(ctx, tx, `SELECT id FROM executors WHERE node_id=$1 AND enabled ORDER BY id`, []any{nodeID}, func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		if !keep[id] {
			gone = append(gone, id)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	t := now()
	for _, id := range gone {
		stale, _, err := reregisterExecutorTx(ctx, tx, id, nil)
		if err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE executors SET enabled=FALSE,updated_at=$1 WHERE id=$2`, t, id); err != nil {
			return nil, err
		}
		if err = appendCoordinationEventTx(ctx, tx, "executor_undeclared", nil, "executor", id, nil, map[string]any{"node_id": nodeID, "stale_leases": stale}); err != nil {
			return nil, err
		}
	}
	if _, err = handOverRetiredDataTx(ctx, tx, nodeID); err != nil {
		return nil, err
	}
	return gone, tx.Commit()
}

// reregisterExecutorTx is ReregisterExecutor in tx: the leases made stale,
// the attempts adopted.
func reregisterExecutorTx(ctx context.Context, tx *sql.Tx, executorID string, adopt []AdoptedAttempt) (int, []string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT a.id,a.execution_id,a.coordination_epoch,l.id,a.state,a.pid,a.process_identity FROM attempts a JOIN leases l ON l.attempt_id=a.id WHERE a.executor_id=$1 AND a.state IN('authorized','running','quiescing') AND l.state IN('prepared','active','releasing','revocation_requested')`, executorID)
	if err != nil {
		return 0, nil, err
	}
	type lost struct {
		attempt, execution, lease string
		epoch                     int64
	}
	claimed := map[string]AdoptedAttempt{}
	for _, a := range adopt {
		if a.ExecutorID == executorID {
			claimed[a.AttemptID] = a
		}
	}
	var values, kept []lost
	for rows.Next() {
		var value lost
		var state string
		var pid sql.NullInt64
		var identity sql.NullString
		if err = rows.Scan(&value.attempt, &value.execution, &value.epoch, &value.lease, &state, &pid, &identity); err != nil {
			rows.Close()
			return 0, nil, err
		}
		if a, ok := claimed[value.attempt]; ok && state != "authorized" && pid.Valid && int(pid.Int64) == a.PID && identity.Valid && identity.String == a.ProcessIdentity {
			kept = append(kept, value)
			continue
		}
		values = append(values, value)
	}
	if err = rows.Close(); err != nil {
		return 0, nil, err
	}
	// A daemon can die after reserving or physically preparing resources but
	// before it creates an attempt. Those leases are equally in-doubt and must
	// block allocation until provider/OS reconciliation proves them free.
	orphanRows, err := tx.QueryContext(ctx, `SELECT l.id,l.execution_id,l.coordination_epoch
		FROM leases l WHERE l.executor_id=$1 AND l.attempt_id IS NULL
		AND l.state IN('reserved','prepared','revocation_requested')`, executorID)
	if err != nil {
		return 0, nil, err
	}
	type orphan struct {
		lease, execution string
		epoch            int64
	}
	var orphans []orphan
	for orphanRows.Next() {
		var value orphan
		if err = orphanRows.Scan(&value.lease, &value.execution, &value.epoch); err != nil {
			orphanRows.Close()
			return 0, nil, err
		}
		orphans = append(orphans, value)
	}
	if err = orphanRows.Close(); err != nil {
		return 0, nil, err
	}
	t := now()
	for _, value := range values {
		if _, err = tx.ExecContext(ctx, `UPDATE attempts SET state='lost',coordination_epoch=coordination_epoch+1 WHERE id=$1`, value.attempt); err != nil {
			return 0, nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE leases SET state='stale',stale_at=$1,coordination_epoch=coordination_epoch+1 WHERE id=$2`, t, value.lease); err != nil {
			return 0, nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE launch_authorizations SET state='revoked',revoked_at=$1 WHERE attempt_id=$2 AND state='issued'`, t, value.attempt); err != nil {
			return 0, nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE execution_requests SET state='terminal',terminal_cause='executor_identity_lost',terminal_at=$1 WHERE id=$2 AND state!='terminal'`, t, value.execution); err != nil {
			return 0, nil, err
		}
		projectID, projectErr := executionProjectIDTx(ctx, tx, value.execution)
		if projectErr != nil {
			return 0, nil, projectErr
		}
		if err = appendCoordinationEventTx(ctx, tx, "attempt_lost", &projectID, "attempt", value.attempt, &value.epoch, map[string]any{"execution_id": value.execution, "lease_id": value.lease}); err != nil {
			return 0, nil, err
		}
	}
	adopted := make([]string, 0, len(kept))
	for _, value := range kept {
		projectID, projectErr := executionProjectIDTx(ctx, tx, value.execution)
		if projectErr != nil {
			return 0, nil, projectErr
		}
		if err = appendCoordinationEventTx(ctx, tx, "attempt_adopted", &projectID, "attempt", value.attempt, &value.epoch, map[string]any{"execution_id": value.execution, "lease_id": value.lease, "executor_id": executorID}); err != nil {
			return 0, nil, err
		}
		adopted = append(adopted, value.attempt)
	}
	for _, value := range orphans {
		if _, err = tx.ExecContext(ctx, `UPDATE leases SET state='stale',stale_at=$1,coordination_epoch=coordination_epoch+1 WHERE id=$2`, t, value.lease); err != nil {
			return 0, nil, err
		}
		projectID, projectErr := executionProjectIDTx(ctx, tx, value.execution)
		if projectErr != nil {
			return 0, nil, projectErr
		}
		if err = appendCoordinationEventTx(ctx, tx, "lease_stale", &projectID, "lease", value.lease, &value.epoch, map[string]any{"execution_id": value.execution, "cause": "executor_identity_lost_before_authorization"}); err != nil {
			return 0, nil, err
		}
	}
	return len(values) + len(orphans), adopted, nil
}

// ErrExecutorLive: a node is not fenced while an executor of it polls.
var ErrExecutorLive = errors.New("an executor of the node is still polling")

// FenceNode settles what the executors of a node whose agent is gone and
// will not come back as it was (the machine lost, its disk replaced) held,
// as if each registered again adopting nothing: their attempts lost, the
// executions terminal, every lease of theirs stale (event node_fenced). A
// stale lease still holds its resources; `kairo resource reconcile
// --confirm-process-absent` frees them once the operator has seen that
// nothing of those attempts runs. Refused while an executor of the node has
// polled within executorLiveWindow (its agent settles its own leases when it
// registers). Returns the leases made stale per executor.
func (s *Store) FenceNode(ctx context.Context, nodeID, actor, reason string) (map[string]int, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	stale, err := fenceNodeTx(ctx, tx, nodeID, actor, reason)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return stale, nil
}

func fenceNodeTx(ctx context.Context, tx *sql.Tx, nodeID, actor, reason string) (map[string]int, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,last_seen_at FROM executors WHERE node_id=$1 ORDER BY id`, nodeID)
	if err != nil {
		return nil, err
	}
	type executor struct {
		id   string
		seen sql.NullString
	}
	var executors []executor
	for rows.Next() {
		var e executor
		if err = rows.Scan(&e.id, &e.seen); err != nil {
			rows.Close()
			return nil, err
		}
		executors = append(executors, e)
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	if len(executors) == 0 {
		return nil, fmt.Errorf("%w: node %s has no executor", ErrNotFound, nodeID)
	}
	for _, e := range executors {
		if !e.seen.Valid {
			continue
		}
		if at, err := time.Parse(time.RFC3339Nano, e.seen.String); err == nil && time.Since(at) < executorLiveWindow {
			return nil, fmt.Errorf("%w: executor %s polled %s ago; restart its agent instead, which settles its leases when it registers", ErrExecutorLive, e.id, time.Since(at).Round(time.Second))
		}
	}
	stale := map[string]int{}
	for _, e := range executors {
		n, _, err := reregisterExecutorTx(ctx, tx, e.id, nil)
		if err != nil {
			return nil, err
		}
		stale[e.id] = n
	}
	if err = appendCoordinationEventTx(ctx, tx, "node_fenced", nil, "node", nodeID, nil, map[string]any{"actor": actor, "reason": reason, "stale_leases": stale}); err != nil {
		return nil, err
	}
	return stale, nil
}
