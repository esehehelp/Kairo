package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"kairo/internal/orchestration"
	"kairo/internal/store/data"
)

type ProjectStatus struct {
	Name        string   `json:"name"`
	SpecDigests []string `json:"spec_digests"`
	// StateCounts counts every task of the project by state, whatever filter
	// selected Tasks.
	StateCounts map[string]int `json:"state_counts"`
	Tasks       []TaskStatus   `json:"tasks"`
}

type TaskStatus struct {
	Name       string          `json:"name"`
	Queue      string          `json:"queue"`
	Policy     string          `json:"policy"`
	State      string          `json:"state"`
	SpecDigest string          `json:"spec_digest"`
	DependsOn  []string        `json:"depends_on"`
	Executions []TaskExecution `json:"executions"`
	Result     json.RawMessage `json:"result,omitempty"`
	CreatedAt  string          `json:"created_at"`
	UpdatedAt  string          `json:"updated_at"`
	// Paused is the closed admission gate holding a pending or running task
	// back (the innermost of its project, queue and task gates), nil when all
	// are open. It is a view, not a state: the task stays pending or running.
	Paused *TaskGate `json:"paused,omitempty"`
}

type TaskExecution struct {
	Ordinal     int     `json:"ordinal"`
	ExecutionID string  `json:"execution_id"`
	Reason      string  `json:"reason"`
	State       string  `json:"state"`
	ExitCode    *int    `json:"exit_code,omitempty"`
	ExitSignal  *string `json:"exit_signal,omitempty"`
	// TerminalCause tells how a terminal execution ended: process_exit,
	// force_stopped, withdrawn_before_start, executor_identity_lost, ...
	TerminalCause *string `json:"terminal_cause,omitempty"`
	AttemptID     *string `json:"attempt_id,omitempty"`
	// ExecutorID runs the attempt, or holds the latest lease before one.
	ExecutorID       *string `json:"executor_id,omitempty"`
	SubmittedAt      string  `json:"submitted_at,omitempty"`
	StartedAt        *string `json:"started_at,omitempty"`
	TerminalAt       *string `json:"terminal_at,omitempty"`
	AttemptStartedAt *string `json:"attempt_started_at,omitempty"`
	ExitedAt         *string `json:"exited_at,omitempty"`
	// Progress is the attempt's latest progress without its free-form detail.
	Progress json.RawMessage `json:"progress,omitempty"`
	// AdmissionWait is the reason code admission planning last gave for an
	// execution that waits (admission_waits).
	AdmissionWait *string                     `json:"admission_wait,omitempty"`
	StreamEpochs  map[string]map[string]int64 `json:"stream_epochs,omitempty"`
}

type plannedOrchestrationDecision struct {
	DecisionKey string
	TaskScopeID string
	Ordinal     int
	Reason      string
	Spec        ExecutionSpec
	// unreadable: the stored execution of the decision could not be read
	unreadable error
}

// invalidDecision: a planned execution its submission refuses, whatever the
// time (planned before plans were checked as their submission checks them,
// or stored unreadable).
type invalidDecision struct{ err error }

func (e invalidDecision) Error() string {
	return "the planned execution is not valid: " + e.err.Error()
}
func (e invalidDecision) Unwrap() error { return e.err }

type currentTaskExecution struct {
	Ordinal         int
	ExecutionID     string
	ExecutionState  string
	TerminalCause   *string
	AttemptID       *string
	AttemptState    *string
	ExitCode        *int
	ExitSignal      *string
	ContinuationRef *string
	LeaseState      *string
}

type orchestrationTaskRow struct {
	taskScopeID   string
	name          string
	queue         string
	policyID      string
	template      string
	state         string
	project       string
	policyVersion int
	// rerunOrdinal: the task was rerun; its next execution gets this ordinal.
	rerunOrdinal *int
}

// ApplyResult is what applying a ProjectSpec did: Created names the tasks it
// declared, Unchanged counts those already declared with the same content,
// of which KeptDeclared names those written the same but expanded otherwise
// now (the defaults changed since): they keep the expansion they were
// declared with.
type ApplyResult struct {
	Idempotent   bool
	Created      []string
	Unchanged    int
	KeptDeclared []string
}

func (s *Store) ApplyProject(ctx context.Context, spec orchestration.Validated) (ApplyResult, error) {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return ApplyResult{}, err
	}
	defer tx.Rollback()
	applied, err := applyProjectTx(ctx, tx, spec)
	if err != nil {
		return ApplyResult{}, err
	}
	return applied, tx.Commit()
}

// applyProjectTx is ApplyProject within tx (a hardware bench declares its
// task in the transaction that creates its run).
func applyProjectTx(ctx context.Context, tx *sql.Tx, spec orchestration.Validated) (ApplyResult, error) {
	projectScope, _, err := ensureScopeTx(ctx, tx, "project", nil, spec.Manifest.Project.Name)
	if err != nil {
		return ApplyResult{}, err
	}
	if err := checkObjectRawsTx(ctx, tx, projectScope.ID, spec.Manifest); err != nil {
		return ApplyResult{}, err
	}
	// from the files the project is declared from (specfiles.go; an apply
	// within the daemon names none)
	if len(spec.Manifest.SpecFiles) > 0 {
		if err := checkSpecFilesTx(ctx, tx, projectScope.ID, spec.Manifest.Project.Name, spec.Manifest.SpecFiles); err != nil {
			return ApplyResult{}, err
		}
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO project_declarations(project_scope_id,spec_digest,spec_json,applied_at) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, projectScope.ID, spec.Digest, string(spec.Normalized), now())
	if err != nil {
		return ApplyResult{}, err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return ApplyResult{}, err
	}
	applied := ApplyResult{Created: []string{}, KeptDeclared: []string{}}
	var conflicts []string
	// the snapshot each source was applied with last (kairo task rerun
	// --source current runs in it), whatever the tasks bound to it
	for name, id := range spec.Manifest.Snapshots {
		known, err := sourceKnownTx(ctx, tx, id)
		if err != nil {
			return ApplyResult{}, err
		}
		if !known {
			continue // a task that runs in it is refused below, saying why
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO project_sources(project_scope_id,source_name,snapshot_id,applied_at) VALUES($1,$2,$3,$4)
			ON CONFLICT(project_scope_id,source_name) DO UPDATE SET snapshot_id=excluded.snapshot_id,applied_at=excluded.applied_at`, projectScope.ID, name, id, now()); err != nil {
			return ApplyResult{}, err
		}
	}

	taskScopes := make(map[string]string, len(spec.Manifest.Tasks))
	for _, task := range spec.Manifest.Tasks {
		declared := spec.Manifest.DeclaredDigests[task.Name]
		var existingDigest, existingScopeID, existingSpec string
		var existingDeclared sql.NullString
		err = tx.QueryRowContext(ctx, `SELECT spec_digest,task_scope_id,declared_digest,spec_json FROM orchestration_tasks WHERE project_scope_id=$1 AND name=$2`, projectScope.ID, task.Name).
			Scan(&existingDigest, &existingScopeID, &existingDeclared, &existingSpec)
		if err == nil {
			taskScopes[task.Name] = existingScopeID
			// declared when Kairo still read a field it no longer does (a
			// task's priority): the same task once read as now, recorded so
			if existingDigest != spec.TaskDigests[task.Name] {
				body, same, err := sameAsReadNow(existingSpec, spec.TaskDigests[task.Name])
				if err != nil {
					return ApplyResult{}, err
				}
				if same {
					if _, err := tx.ExecContext(ctx, `UPDATE orchestration_tasks SET spec_digest=$1,spec_json=$2,declared_digest=COALESCE($3,declared_digest) WHERE task_scope_id=$4`, spec.TaskDigests[task.Name], string(body), nullable(declared), existingScopeID); err != nil {
						return ApplyResult{}, err
					}
					existingDigest = spec.TaskDigests[task.Name]
				}
			}
			if existingDigest == spec.TaskDigests[task.Name] {
				scopes, err := ensureScopePathTx(ctx, tx, ScopePath{Project: spec.Manifest.Project.Name, Queue: task.Queue, Task: task.Name})
				if err != nil {
					return ApplyResult{}, err
				}
				if existingScopeID != scopes.Task.ID {
					conflicts = append(conflicts, spec.Manifest.Project.Name+"/"+task.Name)
					continue
				}
				applied.Unchanged++
				// written as it is now: what a later change of the defaults
				// is told apart from (issue #52)
				if !existingDeclared.Valid && declared != "" {
					if _, err := tx.ExecContext(ctx, `UPDATE orchestration_tasks SET declared_digest=$1 WHERE task_scope_id=$2`, declared, existingScopeID); err != nil {
						return ApplyResult{}, err
					}
				}
				continue
			}
			// written the same, expanded otherwise: the defaults changed
			// since; the task stays the one declared (issue #52)
			if existingDeclared.Valid && declared != "" && existingDeclared.String == declared {
				applied.Unchanged++
				applied.KeptDeclared = append(applied.KeptDeclared, task.Name)
				continue
			}
			conflicts = append(conflicts, spec.Manifest.Project.Name+"/"+task.Name)
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return ApplyResult{}, err
		}
		scopes, err := ensureScopePathTx(ctx, tx, ScopePath{Project: spec.Manifest.Project.Name, Queue: task.Queue, Task: task.Name})
		if err != nil {
			return ApplyResult{}, err
		}
		taskScopes[task.Name] = scopes.Task.ID
		taskBody, err := json.Marshal(task)
		if err != nil {
			return ApplyResult{}, err
		}
		executionBody, err := json.Marshal(task.Execution)
		if err != nil {
			return ApplyResult{}, err
		}
		// bound to the snapshot this apply made of its source, for good
		var snapshot any
		if source := task.Execution.Source; source != "" {
			id := spec.Manifest.Snapshots[source]
			if id == "" {
				return ApplyResult{}, fmt.Errorf("task %q runs in source %q, of which this apply sent no snapshot (apply with a kairo that makes them)", task.Name, source)
			}
			known, err := sourceKnownTx(ctx, tx, id)
			if err != nil {
				return ApplyResult{}, err
			}
			if !known {
				return ApplyResult{}, fmt.Errorf("task %q: snapshot %s of source %q was not sent to the daemon", task.Name, id, source)
			}
			snapshot = id
		}
		// bound to the digest this apply resolved its image to, for good
		var image any
		if name := task.Execution.Image; name != "" {
			pin := spec.Manifest.ImagePins[name]
			if pin == "" {
				return ApplyResult{}, fmt.Errorf("task %q runs in image %q, of which this apply sent no digest (apply with a kairo that resolves them)", task.Name, name)
			}
			image = pin
		}
		stamp := now()
		if _, err = tx.ExecContext(ctx, `INSERT INTO orchestration_tasks(task_scope_id,project_scope_id,name,queue_name,policy_id,policy_version,spec_digest,spec_json,execution_template_json,state,created_at,updated_at,source_snapshot_id,image_ref,declared_digest) VALUES($1,$2,$3,$4,$5,1,$6,$7,$8,'pending',$9,$10,$11,$12,$13)`, scopes.Task.ID, projectScope.ID, task.Name, task.Queue, policyID(task.Policy), spec.TaskDigests[task.Name], string(taskBody), string(executionBody), stamp, stamp, snapshot, image, nullable(declared)); err != nil {
			return ApplyResult{}, err
		}
		applied.Created = append(applied.Created, task.Name)
	}
	if len(conflicts) > 0 {
		// Every conflicting task is named, so the operator sees them all at once.
		return ApplyResult{}, fmt.Errorf("%w: %s", ErrOrchestrationConflict, strings.Join(conflicts, ", "))
	}
	// A dependency the file does not declare is a task the project already
	// has, declared by another file (issue #12): it is depended on as one the
	// file declares (succeeded: satisfied; not: the dependant is blocked).
	var unknown []string
	for _, name := range spec.ExternalDependencies() {
		var scopeID, policy string
		err := tx.QueryRowContext(ctx, `SELECT task_scope_id,policy_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name=$2`, projectScope.ID, name).Scan(&scopeID, &policy)
		if errors.Is(err, sql.ErrNoRows) {
			unknown = append(unknown, name)
			continue
		}
		if err != nil {
			return ApplyResult{}, err
		}
		// a persistent task never succeeds: nothing can wait for it
		if policy == policyPersistent {
			return ApplyResult{}, fmt.Errorf("depends on %s, a persistent task (%s), which never succeeds", name, orchestration.PolicyPersistent)
		}
		taskScopes[name] = scopeID
	}
	if len(unknown) > 0 {
		return ApplyResult{}, fmt.Errorf("depends on %s, which neither this file nor an earlier apply of project %s declares", strings.Join(unknown, ", "), spec.Manifest.Project.Name)
	}
	// the dependencies of the tasks declared now: a task declared before
	// keeps the ones it was declared with (one kept as declared while the
	// project's tasks were renamed by a merge would otherwise gain another)
	created := map[string]bool{}
	for _, name := range applied.Created {
		created[name] = true
	}
	for _, task := range spec.Manifest.Tasks {
		if !created[task.Name] {
			continue
		}
		for _, dependency := range task.DependsOn {
			if _, err = tx.ExecContext(ctx, `INSERT INTO orchestration_task_dependencies(task_scope_id,dependency_task_scope_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, taskScopes[task.Name], taskScopes[dependency]); err != nil {
				return ApplyResult{}, err
			}
		}
	}
	applied.Idempotent = inserted == 0
	return applied, nil
}

// sameAsReadNow reports whether a task stored as stored (its spec_json) is,
// read as a declaration is read now (a field no longer read cleared), the
// task of digest: its body then.
func sameAsReadNow(stored, digest string) ([]byte, bool, error) {
	var task orchestration.Task
	if err := json.Unmarshal([]byte(stored), &task); err != nil {
		return nil, false, nil
	}
	task.Execution.Priority = nil
	for _, read := range []orchestration.Execution{task.Execution, orchestration.Unplaced(task.Execution)} {
		task.Execution = read
		body, err := json.Marshal(task)
		if err != nil {
			return nil, false, err
		}
		if sum := sha256.Sum256(body); hex.EncodeToString(sum[:]) == digest {
			return body, true, nil
		}
	}
	return nil, false, nil
}

// ReconcileProjectTasks plans the executions of project tasks and submits
// them, then orders what the data around executions needs (input fetches,
// output landings, regenerations). Each step runs whatever another met, and
// each planned execution is submitted on its own: a failure (the database
// away a moment) is named and met again by the next pass, not left to stop
// the rest; what is wrong with one task blocks that task (planProjectTask,
// submitOrchestrationDecision).
func (s *Store) ReconcileProjectTasks(ctx context.Context) error {
	var errs []error
	if err := s.planProjectTasks(ctx); err != nil {
		errs = append(errs, fmt.Errorf("planning tasks: %w", err))
	}
	decisions, err := s.pendingOrchestrationDecisions(ctx)
	if err != nil {
		errs = append(errs, fmt.Errorf("reading planned executions: %w", err))
	}
	for _, decision := range decisions {
		if err := s.submitOrchestrationDecision(ctx, decision); err != nil {
			errs = append(errs, fmt.Errorf("submitting decision %s: %w", decision.DecisionKey, err))
		}
	}
	for _, step := range []struct {
		name string
		run  func(context.Context) error
	}{{"ordering input fetches", s.OrderInputFetches}, {"reconciling output landings", s.ReconcileOutputLandings}, {"ordering regenerations", s.OrderRegenerations}} {
		if err := step.run(ctx); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", step.name, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Store) planProjectTasks(ctx context.Context) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT t.task_scope_id,t.project_scope_id,t.name,t.queue_name,t.policy_id,t.policy_version,t.execution_template_json,t.state,p.external_key,t.rerun_ordinal FROM orchestration_tasks t JOIN coordination_scopes p ON p.id=t.project_scope_id WHERE t.state IN('pending','running') ORDER BY p.external_key,t.name`)
	if err != nil {
		return err
	}
	var tasks []orchestrationTaskRow
	for rows.Next() {
		var task orchestrationTaskRow
		var projectScopeID string
		if err := rows.Scan(&task.taskScopeID, &projectScopeID, &task.name, &task.queue, &task.policyID, &task.policyVersion, &task.template, &task.state, &task.project, &task.rerunOrdinal); err != nil {
			rows.Close()
			return err
		}
		tasks = append(tasks, task)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if tasks, err = dependenciesFirst(ctx, tx, tasks); err != nil {
		return err
	}
	// each task on its own: what fails one (a statement refused) is undone
	// to before it and named, and the pass plans the others
	var failed []error
	for _, task := range tasks {
		if _, err := tx.ExecContext(ctx, `SAVEPOINT plan_task`); err != nil {
			return err
		}
		err := planProjectTask(ctx, tx, task)
		if err != nil {
			if _, undo := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT plan_task`); undo != nil {
				return errors.Join(err, undo)
			}
			failed = append(failed, fmt.Errorf("task %s/%s: %w", task.project, task.name, err))
		}
		if _, err := tx.ExecContext(ctx, `RELEASE SAVEPOINT plan_task`); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return errors.Join(failed...)
}

func dependenciesFirst(ctx context.Context, tx *sql.Tx, tasks []orchestrationTaskRow) ([]orchestrationTaskRow, error) {
	index := make(map[string]int, len(tasks))
	ids := make([]string, len(tasks))
	for i, task := range tasks {
		index[task.taskScopeID] = i
		ids[i] = task.taskScopeID
	}
	after := map[string][]string{}
	err := eachRow(ctx, tx, `SELECT task_scope_id,dependency_task_scope_id FROM orchestration_task_dependencies WHERE task_scope_id=ANY($1::text[]) AND dependency_task_scope_id=ANY($1::text[])`, []any{ids}, func(rows *sql.Rows) error {
		var task, dependency string
		if err := rows.Scan(&task, &dependency); err != nil {
			return err
		}
		after[task] = append(after[task], dependency)
		return nil
	})
	if err != nil {
		return nil, err
	}
	ordered := make([]orchestrationTaskRow, 0, len(tasks))
	state := make(map[string]int, len(tasks))
	var visit func(string)
	visit = func(id string) {
		if state[id] != 0 {
			return
		}
		state[id] = 1
		for _, dependency := range after[id] {
			visit(dependency)
		}
		state[id] = 2
		ordered = append(ordered, tasks[index[id]])
	}
	for _, task := range tasks {
		visit(task.taskScopeID)
	}
	return ordered, nil
}

// planProjectTask is the pass of planProjectTasks over one task: its state
// from its dependencies and its current execution, and its next execution
// planned when one is due. What is wrong with the task itself (its
// declaration makes no execution Kairo runs) blocks it, with why.
func planProjectTask(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow) error {
	if task.policyID != policyRunToCompletion && task.policyID != policyPersistent || task.policyVersion != 1 {
		return updateTaskState(ctx, tx, task.taskScopeID, "blocked", map[string]any{"reason": fmt.Sprintf("unsupported journaled policy %s@v%d", task.policyID, task.policyVersion)})
	}
	ready, blocked, err := taskDependenciesReady(ctx, tx, task.taskScopeID)
	if err != nil {
		return err
	}
	if blocked {
		if err := updateTaskState(ctx, tx, task.taskScopeID, "blocked", map[string]string{"reason": "dependency did not succeed"}); err != nil {
			return err
		}
		return nil
	}
	if !ready {
		return nil
	}
	current, err := loadCurrentTaskExecution(ctx, tx, task.taskScopeID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// A rerun runs the declaration again from an ordinal past every earlier
	// execution, which is never read as the task's outcome again.
	if task.rerunOrdinal != nil && (err != nil || current.Ordinal < *task.rerunOrdinal) {
		trigger, continuation, err := rerunTriggerTx(ctx, tx, task.taskScopeID, *task.rerunOrdinal)
		if err != nil {
			return err
		}
		if err := planOrBlock(ctx, tx, task, *task.rerunOrdinal, "rerun", trigger, continuation); err != nil {
			return err
		}
		return nil
	}
	if err != nil {
		if err := planOrBlock(ctx, tx, task, 0, "initial", map[string]any{"dependencies_succeeded": true}, nil); err != nil {
			return err
		}
		return nil
	}
	// A gang is read as a whole: terminal only when every rank is, and so on.
	gang, err := gangAggregateTx(ctx, tx, &current)
	if err != nil {
		return err
	}
	if current.ExecutionState != "terminal" {
		if err := updateTaskState(ctx, tx, task.taskScopeID, "running", nil); err != nil {
			return err
		}
		return nil
	}
	// A forced pause ended this execution (or a rank of its gang): the task
	// is stopped once nothing of it holds resources. No continuation or
	// restart is planned, whatever the exit or checkpoint.
	stopped, err := forceStoppedTx(ctx, tx, current.ExecutionID)
	if err != nil {
		return err
	}
	if stopped != nil && (current.AttemptState == nil || *current.AttemptState != "lost") {
		if (current.AttemptID == nil || (current.AttemptState != nil && *current.AttemptState == "quiesced")) && (current.LeaseState == nil || *current.LeaseState == "released") {
			if err := updateTaskState(ctx, tx, task.taskScopeID, "stopped", stopped); err != nil {
				return err
			}
		}
		return nil
	}
	// Withdrawn before it started by an execution withdraw: the task was
	// cancelled, it did not fail. (A task cancel sets the state itself.)
	if current.AttemptID == nil && current.TerminalCause != nil && *current.TerminalCause == "withdrawn_before_start" {
		if err := updateTaskState(ctx, tx, task.taskScopeID, "cancelled", map[string]any{"reason": "withdrawn before start", "execution_id": current.ExecutionID}); err != nil {
			return err
		}
		return nil
	}
	// A persistent task runs again whenever its execution ended, however
	// (persistent.go).
	if task.policyID == policyPersistent {
		return planPersistentTask(ctx, tx, task, current)
	}
	if current.AttemptID == nil {
		if err := updateTaskState(ctx, tx, task.taskScopeID, "failed", map[string]any{"reason": "execution terminal before attempt", "execution_id": current.ExecutionID, "terminal_cause": current.TerminalCause}); err != nil {
			return err
		}
		return nil
	}
	// A gang that suspended, or lost a member, goes on only from a
	// checkpoint every member published, or is blocked (gangcheckpoint.go).
	if gang.gang {
		var template orchestration.Execution
		if err := json.Unmarshal([]byte(task.template), &template); err != nil {
			return updateTaskState(ctx, tx, task.taskScopeID, "blocked", map[string]any{"reason": "the task's stored execution cannot be read: " + err.Error()})
		}
		handled, err := gangContinuationTx(ctx, tx, task, current, template)
		if err != nil {
			return err
		}
		if handled {
			return nil
		}
	}
	// A lost attempt of a task declared continue_after_loss: once nothing of
	// it can run any more (its lease released: by the daemon after a reboot
	// or a launch cut short, or by kairo resource reconcile), the task goes
	// on from its latest published checkpoint, on the node that published
	// it (the reference is a path there); with none it is blocked as any.
	if !gang.gang && current.TerminalCause != nil && *current.TerminalCause == "executor_identity_lost" {
		var template orchestration.Execution
		if err := json.Unmarshal([]byte(task.template), &template); err != nil {
			return updateTaskState(ctx, tx, task.taskScopeID, "blocked", map[string]any{"reason": "the task's stored execution cannot be read: " + err.Error()})
		}
		if template.ContinueAfterLoss {
			if (current.AttemptState != nil && *current.AttemptState == "lost") || (current.LeaseState != nil && *current.LeaseState != "released") {
				if err := updateTaskState(ctx, tx, task.taskScopeID, "running", map[string]any{"reason": "attempt identity lost: goes on from its latest checkpoint once its lease is released", "execution_id": current.ExecutionID, "attempt_id": current.AttemptID}); err != nil {
					return err
				}
				return nil
			}
			checkpoint, found, err := taskCheckpointTx(ctx, tx, task.taskScopeID, "")
			if err != nil {
				return err
			}
			if found {
				trigger := map[string]any{"predecessor_execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "origin": "attempt_lost", "command_id": checkpoint.commandID, "continuation_ref": checkpoint.ref, "node": checkpoint.node}
				if err := planOrBlock(ctx, tx, task, current.Ordinal+1, "loss_continuation", trigger, &checkpoint.ref); err != nil {
					return err
				}
				return nil
			}
			if err := updateTaskState(ctx, tx, task.taskScopeID, "blocked", map[string]any{"reason": "attempt identity lost; no checkpoint to continue from", "execution_id": current.ExecutionID, "attempt_id": current.AttemptID}); err != nil {
				return err
			}
			return nil
		}
	}
	// lost, or lost and reconciled before this pass saw it (no exit then)
	if (current.AttemptState != nil && *current.AttemptState == "lost") || (current.TerminalCause != nil && *current.TerminalCause == "executor_identity_lost" && current.ExitCode == nil) {
		if err := updateTaskState(ctx, tx, task.taskScopeID, "blocked", map[string]any{"reason": "attempt identity lost", "execution_id": current.ExecutionID, "attempt_id": current.AttemptID}); err != nil {
			return err
		}
		return nil
	}
	if current.AttemptState == nil || *current.AttemptState != "quiesced" || current.LeaseState == nil || *current.LeaseState != "released" {
		return nil
	}
	succeeded := current.ExitCode != nil && *current.ExitCode == 0 && (current.ExitSignal == nil || *current.ExitSignal == "")
	// A gang rank failed to launch after other ranks had started: the gang
	// never ran as a whole, so run it again from the start; not again
	// after gangRestartsInARow such restarts (a launch that fails each
	// time: the task fails as its last execution did).
	restarts, err := gangRestartsInARowTx(ctx, tx, task.taskScopeID)
	if err != nil {
		return err
	}
	if gang.gang && gang.launchAborted && !succeeded && restarts < gangRestartsInARow {
		trigger := map[string]any{"predecessor_execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "origin": "gang_launch"}
		if err := planOrBlock(ctx, tx, task, current.Ordinal+1, "gang_restart", trigger, nil); err != nil {
			return err
		}
		return nil
	}
	// A node quarantine terminated this attempt (it could not checkpoint):
	// run the task again from the start instead of failing it. For a gang,
	// any rank terminated by a quarantine counts.
	terminated := gang.quarantined
	if !gang.gang {
		if terminated, err = quarantineTerminatedTx(ctx, tx, *current.AttemptID); err != nil {
			return err
		}
	}
	if terminated && !succeeded {
		trigger := map[string]any{"predecessor_execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "origin": "node_quarantine"}
		if err := planOrBlock(ctx, tx, task, current.Ordinal+1, "quarantine_restart", trigger, nil); err != nil {
			return err
		}
		return nil
	}
	commandID, commandOrigin, commandState, err := latestAttemptCommand(ctx, tx, *current.AttemptID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && commandState == "checkpointed" && current.ContinuationRef != nil {
		trigger := map[string]any{"predecessor_execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "command_id": commandID, "origin": commandOrigin, "continuation_ref": *current.ContinuationRef}
		if err := planOrBlock(ctx, tx, task, current.Ordinal+1, "continuation", trigger, current.ContinuationRef); err != nil {
			return err
		}
		return nil
	}
	if current.ExitCode != nil && *current.ExitCode == 0 && (current.ExitSignal == nil || *current.ExitSignal == "") {
		if err := updateTaskState(ctx, tx, task.taskScopeID, "succeeded", map[string]any{"reason": "exit zero", "execution_id": current.ExecutionID, "attempt_id": *current.AttemptID}); err != nil {
			return err
		}
		return nil
	}
	if err == nil {
		if err := updateTaskState(ctx, tx, task.taskScopeID, "failed", map[string]any{"reason": "suspend did not publish a continuation", "execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "command_id": commandID, "origin": commandOrigin, "command_state": commandState}); err != nil {
			return err
		}
		return nil
	}
	if err := updateTaskState(ctx, tx, task.taskScopeID, "failed", map[string]any{"reason": "nonzero or signaled exit", "execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "exit_code": current.ExitCode, "exit_signal": current.ExitSignal}); err != nil {
		return err
	}
	return nil
}

func taskDependenciesReady(ctx context.Context, tx *sql.Tx, taskScopeID string) (bool, bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT t.state FROM orchestration_task_dependencies d JOIN orchestration_tasks t ON t.task_scope_id=d.dependency_task_scope_id WHERE d.task_scope_id=$1`, taskScopeID)
	if err != nil {
		return false, false, err
	}
	defer rows.Close()
	ready := true
	for rows.Next() {
		var state string
		if err := rows.Scan(&state); err != nil {
			return false, false, err
		}
		if state == "failed" || state == "blocked" || state == "stopped" || state == "cancelled" {
			return false, true, nil
		}
		if state != "succeeded" {
			ready = false
		}
	}
	return ready, false, rows.Err()
}

func loadCurrentTaskExecution(ctx context.Context, tx *sql.Tx, taskScopeID string) (currentTaskExecution, error) {
	var value currentTaskExecution
	err := tx.QueryRowContext(ctx, `SELECT te.execution_ordinal,e.id,e.state,e.terminal_cause,a.id,a.state,a.exit_code,a.exit_signal,a.continuation_ref,l.state FROM orchestration_task_executions te JOIN execution_requests e ON e.id=te.execution_id LEFT JOIN attempts a ON a.execution_id=e.id`+latestLeaseJoin+` WHERE te.task_scope_id=$1 ORDER BY te.execution_ordinal DESC LIMIT 1`, taskScopeID).Scan(&value.Ordinal, &value.ExecutionID, &value.ExecutionState, &value.TerminalCause, &value.AttemptID, &value.AttemptState, &value.ExitCode, &value.ExitSignal, &value.ContinuationRef, &value.LeaseState)
	return value, err
}

func latestAttemptCommand(ctx context.Context, tx *sql.Tx, attemptID string) (string, string, string, error) {
	var id, origin, state string
	err := tx.QueryRowContext(ctx, `SELECT id,origin,state FROM commands WHERE attempt_id=$1 AND kind='suspend' ORDER BY created_at DESC LIMIT 1`, attemptID).Scan(&id, &origin, &state)
	return id, origin, state, err
}

// taskCheckpoint is a checkpoint a task published: the command acknowledged
// checkpointed with it (a suspend's or a checkpoint command's), its
// reference, and the node of the attempt that published it (a path there).
type taskCheckpoint struct {
	commandID, ref, node string
}

// taskCheckpointTx is the task's latest published checkpoint, or the one of
// command commandID when it names one; found is false when there is none.
func taskCheckpointTx(ctx context.Context, q queryer, taskScopeID, commandID string) (taskCheckpoint, bool, error) {
	query := `SELECT c.id,c.payload_json::jsonb->>'continuation_ref',x.node_id FROM commands c
		JOIN orchestration_task_executions te ON te.execution_id=c.execution_id
		JOIN attempts a ON a.id=c.attempt_id JOIN executors x ON x.id=a.executor_id
		WHERE te.task_scope_id=$1 AND c.state='checkpointed' AND COALESCE(c.payload_json::jsonb->>'continuation_ref','')<>''`
	args := []any{taskScopeID}
	if commandID != "" {
		query += ` AND c.id=$2`
		args = append(args, commandID)
	}
	query += ` ORDER BY c.updated_at::timestamptz DESC,c.id DESC LIMIT 1`
	var cp taskCheckpoint
	err := q.QueryRowContext(ctx, query, args...).Scan(&cp.commandID, &cp.ref, &cp.node)
	if errors.Is(err, sql.ErrNoRows) {
		return taskCheckpoint{}, false, nil
	}
	return cp, err == nil, err
}

func planTaskExecution(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, ordinal int, reason string, trigger map[string]any, continuation *string) error {
	_, err := planTaskExecutionDecision(ctx, tx, task, ordinal, reason, trigger, continuation)
	return err
}

// planTaskExecutionDecision is planTaskExecution, returning the decision it
// planned (or found already planned).
func planTaskExecutionDecision(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, ordinal int, reason string, trigger map[string]any, continuation *string) (plannedOrchestrationDecision, error) {
	triggerBody, err := json.Marshal(trigger)
	if err != nil {
		return plannedOrchestrationDecision{}, err
	}
	decisionKey := orchestrationDecisionKey(task.taskScopeID, ordinal, reason, string(triggerBody))
	var template orchestration.Execution
	if err := json.Unmarshal([]byte(task.template), &template); err != nil {
		return plannedOrchestrationDecision{}, unrunnableTask{"the task's stored execution cannot be read: " + err.Error()}
	}
	spec, err := taskExecutionSpec(ScopePath{Project: task.project, Queue: task.queue, Task: task.name}, template, orchestrationClientRequestID(decisionKey), continuation)
	spec.Persistent = task.policyID == policyPersistent
	if err != nil {
		return plannedOrchestrationDecision{}, err
	}
	if spec.SourceSnapshot, err = taskSourceTx(ctx, tx, task.taskScopeID); err != nil {
		return plannedOrchestrationDecision{}, err
	}
	if spec.Image, err = taskImageTx(ctx, tx, task.taskScopeID); err != nil {
		return plannedOrchestrationDecision{}, err
	}
	// a continuation goes on from one published checkpoint: its command
	if id, _ := trigger["command_id"].(string); continuation != nil && id != "" {
		spec.InputCheckpointCommand = id
	}
	// and runs what its predecessor ran (a rerun in another snapshot goes on
	// in that snapshot); one reading streams runs what made its checkpoint
	// (its stages are part of where its streams stand: they stay where the
	// checkpoint's ran when a rerun runs the program in another snapshot)
	stages := ""
	if len(spec.Streams) > 0 && spec.InputCheckpointCommand != "" {
		var snapshot, streamSnapshot, image sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT e.source_snapshot_id,e.stream_snapshot_id,e.image_ref FROM commands c JOIN execution_requests e ON e.id=c.execution_id WHERE c.id=$1`,
			spec.InputCheckpointCommand).Scan(&snapshot, &streamSnapshot, &image); err != nil {
			return plannedOrchestrationDecision{}, err
		}
		spec.SourceSnapshot, spec.Image = snapshot.String, image.String
		stages = snapshot.String
		if streamSnapshot.Valid {
			stages = streamSnapshot.String
		}
	} else if pred, _ := trigger["predecessor_execution_id"].(string); pred != "" && (reason == "continuation" || reason == "loss_continuation") {
		var snapshot, image sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT source_snapshot_id,image_ref FROM execution_requests WHERE id=$1`, pred).Scan(&snapshot, &image); err != nil {
			return plannedOrchestrationDecision{}, err
		}
		if snapshot.Valid {
			spec.SourceSnapshot = snapshot.String
		}
		if image.Valid {
			spec.Image = image.String
		}
	}
	// a rerun in another snapshot of the task's source (kairo task rerun
	// --source) runs in it; the execution records which
	if id, _ := trigger["source_snapshot_id"].(string); reason == "rerun" && id != "" {
		spec.SourceSnapshot = id
	}
	if stages != "" && stages != spec.SourceSnapshot {
		spec.StreamSnapshot = stages
	}
	// a rerun ordered to make temporal data again goes on the node that lacks
	// it, one from a checkpoint on the node of the checkpoint; so does a
	// continuation after a loss (its reference is a path there)
	if reason == "rerun" {
		node, err := rerunNodeTx(ctx, tx, task.taskScopeID, ordinal)
		if err != nil {
			return plannedOrchestrationDecision{}, err
		}
		if node != "" && spec.Gang == nil {
			if err = pinNodeSpec(&spec, node); err != nil {
				return plannedOrchestrationDecision{}, err
			}
		}
	}
	if reason == "loss_continuation" {
		node, _ := trigger["node"].(string)
		// on the node holding its run's output directory now, which holds
		// the checkpoint (/kairo/output): it may have moved since the
		// checkpoint was published (data/outputlandings.go)
		if pred, _ := trigger["predecessor_execution_id"].(string); pred != "" {
			runID, err := data.RunIDTx(ctx, tx, pred)
			if err != nil {
				return plannedOrchestrationDecision{}, err
			}
			declared, err := data.DeclaredStores(ctx, tx)
			if err != nil {
				return plannedOrchestrationDecision{}, err
			}
			if home, ok, err := data.RunOutputHomeTx(ctx, tx, declared, runID); err != nil {
				return plannedOrchestrationDecision{}, err
			} else if ok {
				node = home.NodeID
			}
		}
		if node != "" && spec.Gang == nil {
			if err = pinNodeSpec(&spec, node); err != nil {
				return plannedOrchestrationDecision{}, err
			}
		}
	}
	// a gang's continuation: each member from its own part of the round, on
	// the node of its run's output directory (gangcheckpoint.go)
	if err = applyGangContinuation(&spec, trigger); err != nil {
		return plannedOrchestrationDecision{}, err
	}
	if err = pinInputNodeTx(ctx, tx, task.project, &spec); err != nil {
		return plannedOrchestrationDecision{}, err
	}
	// checked as its submission will check it: a plan that can never be
	// submitted is not made (the task is blocked with why)
	if _, _, _, err = normalizeExecutionSpec(spec); err != nil {
		return plannedOrchestrationDecision{}, unrunnableTask{"the task's execution is not valid: " + err.Error()}
	}
	specBody, err := json.Marshal(spec)
	if err != nil {
		return plannedOrchestrationDecision{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO orchestration_decisions(decision_key,task_scope_id,execution_ordinal,reason,trigger_json,execution_spec_json,state,created_at) VALUES($1,$2,$3,$4,$5,$6,'planned',$7) ON CONFLICT DO NOTHING`, decisionKey, task.taskScopeID, ordinal, reason, string(triggerBody), string(specBody), now())
	return plannedOrchestrationDecision{DecisionKey: decisionKey, TaskScopeID: task.taskScopeID, Ordinal: ordinal, Reason: reason, Spec: spec}, err
}

// unrunnableTask: a task's declaration makes no execution Kairo runs, whatever
// the time (an execution its submission would refuse: a RAM past what is
// counted, a stored declaration that cannot be read). The orchestration pass
// blocks such a task with the reason; a rerun of it is refused.
type unrunnableTask struct{ reason string }

func (e unrunnableTask) Error() string { return e.reason }

// planOrBlock plans the task's next execution (planTaskExecution); a task
// whose declaration makes none Kairo runs now is blocked with the reason,
// so that it does not fail the pass that plans every other task.
func planOrBlock(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, ordinal int, reason string, trigger map[string]any, continuation *string) error {
	err := planTaskExecution(ctx, tx, task, ordinal, reason, trigger, continuation)
	var u unrunnableTask
	if errors.As(err, &u) {
		return updateTaskState(ctx, tx, task.taskScopeID, "blocked", map[string]any{"reason": u.reason})
	}
	return err
}

// taskExecutionSpec is the execution a task's template declares.
func taskExecutionSpec(scope ScopePath, template orchestration.Execution, clientRequestID string, continuation *string) (ExecutionSpec, error) {
	executor, err := json.Marshal(template.Executor)
	if err != nil {
		return ExecutionSpec{}, err
	}
	spec := ExecutionSpec{
		ClientRequestID:      clientRequestID,
		Scope:                scope,
		Argv:                 template.Argv,
		CWD:                  template.CWD,
		ExecutorSelector:     executor,
		Checkpointable:       template.Checkpointable,
		Preemptible:          template.Preemptible,
		InputContinuationRef: continuation,
		Exclusive:            convertExclusive(template.Exclusive),
		Capacity:             convertCapacity(template.Capacity),
		Env:                  template.Env,
		ScratchTmpdir:        template.ScratchTmpdir,
		Ports:                convertPorts(template.Ports),
		Inputs:               template.Inputs,
		Confine:              template.Confine,
		Store:                template.Store,
		Regenerable:          template.Regenerable,
		NotBefore:            string(template.NotBefore),
		FinishBy:             string(template.FinishBy),
		Streams:              template.StreamDecls,
		Secrets:              template.Secrets,
	}
	// what each stream's loader holds is the task's too
	ram, err := template.RAMWithStreams()
	if err != nil {
		return ExecutionSpec{}, unrunnableTask{"the task's execution is not valid: " + err.Error()}
	}
	spec.Capacity.RAMBytes = ram
	// A continuation goes on from where its run was suspended: it started
	// long ago, so a start_by says nothing of it.
	if continuation == nil {
		spec.StartBy = string(template.StartBy)
	}
	if template.Gang != nil {
		gang := GangSpec{Size: template.Gang.Size, Port: template.Gang.Port, MaxRTTMillis: template.Gang.MaxRTTMillis, MinMiBPerSecond: template.Gang.MinMiBPerSecond, Metered: template.Gang.Metered}
		for _, r := range template.Gang.Ranks {
			rank := GangRank{Rank: r.Rank, Argv: r.Argv, CWD: r.CWD, Env: r.Env}
			if r.Executor != nil {
				if rank.ExecutorSelector, err = json.Marshal(r.Executor); err != nil {
					return ExecutionSpec{}, err
				}
			}
			if r.Exclusive != nil {
				exclusive := convertExclusive(*r.Exclusive)
				rank.Exclusive = &exclusive
			}
			if r.Capacity != nil {
				capacity := convertCapacity(*r.Capacity)
				rank.Capacity = &capacity
			}
			gang.Ranks = append(gang.Ranks, rank)
		}
		spec.Gang = &gang
	}
	return spec, nil
}

func (s *Store) pendingOrchestrationDecisions(ctx context.Context) ([]plannedOrchestrationDecision, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT decision_key,task_scope_id,execution_ordinal,reason,execution_spec_json FROM orchestration_decisions WHERE state='planned' ORDER BY created_at,decision_key`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var values []plannedOrchestrationDecision
	for rows.Next() {
		var value plannedOrchestrationDecision
		var body string
		if err := rows.Scan(&value.DecisionKey, &value.TaskScopeID, &value.Ordinal, &value.Reason, &body); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(body), &value.Spec); err != nil {
			value.unreadable = err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

// submitOrchestrationDecision submits a planned decision's execution and
// records it as the task's, in one transaction that first checks the decision
// is still planned: a decision a cancel or rerun abandoned after it was read is
// never submitted, and a cancel committed after the submission finds the
// execution live and withdraws it. One its submission refuses whatever the
// time (invalidDecision) is abandoned instead, and its task blocked with why:
// it is not met again by every pass.
func (s *Store) submitOrchestrationDecision(ctx context.Context, decision plannedOrchestrationDecision) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, _, err = submitOrchestrationDecisionTx(ctx, tx, decision)
	var invalid invalidDecision
	if errors.As(err, &invalid) {
		err = abandonInvalidDecisionTx(ctx, tx, decision, invalid)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

// abandonInvalidDecisionTx abandons a planned decision that cannot be
// submitted and blocks its task with why, if it is still planned and its
// task not cancelled.
func abandonInvalidDecisionTx(ctx context.Context, tx *sql.Tx, decision plannedOrchestrationDecision, invalid invalidDecision) error {
	var state, taskState string
	if err := tx.QueryRowContext(ctx, `SELECT d.state,t.state FROM orchestration_decisions d JOIN orchestration_tasks t ON t.task_scope_id=d.task_scope_id WHERE d.decision_key=$1`, decision.DecisionKey).Scan(&state, &taskState); err != nil {
		return err
	}
	if state != "planned" || taskState == "cancelled" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE orchestration_decisions SET state='abandoned' WHERE decision_key=$1 AND state='planned'`, decision.DecisionKey); err != nil {
		return err
	}
	return updateTaskState(ctx, tx, decision.TaskScopeID, "blocked", map[string]any{"reason": invalid.Error(), "decision_key": decision.DecisionKey})
}

// submitOrchestrationDecisionTx is submitOrchestrationDecision within tx: the
// execution as submitted and its id ("" when the decision is no longer to be
// submitted).
func submitOrchestrationDecisionTx(ctx context.Context, tx *sql.Tx, decision plannedOrchestrationDecision) (ExecutionSpec, string, error) {
	if decision.unreadable != nil {
		return ExecutionSpec{}, "", invalidDecision{decision.unreadable}
	}
	spec, _, digest, err := normalizeExecutionSpec(decision.Spec)
	if err != nil {
		return spec, "", invalidDecision{err}
	}
	var state, taskState string
	if err = tx.QueryRowContext(ctx, `SELECT d.state,t.state FROM orchestration_decisions d JOIN orchestration_tasks t ON t.task_scope_id=d.task_scope_id WHERE d.decision_key=$1`, decision.DecisionKey).Scan(&state, &taskState); err != nil {
		return spec, "", err
	}
	if state != "planned" || taskState == "cancelled" {
		return spec, "", nil
	}
	executionID, _, err := submitExecutionTx(ctx, tx, spec, digest)
	if err != nil {
		return spec, "", err
	}
	stamp := now()
	if _, err = tx.ExecContext(ctx, `UPDATE orchestration_decisions SET state='submitted',execution_id=$1,submitted_at=$2 WHERE decision_key=$3`, executionID, stamp, decision.DecisionKey); err != nil {
		return spec, "", err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO orchestration_task_executions(task_scope_id,execution_ordinal,execution_id,decision_key,reason,created_at) VALUES($1,$2,$3,$4,$5,$6)`, decision.TaskScopeID, decision.Ordinal, executionID, decision.DecisionKey, decision.Reason, stamp); err != nil {
		return spec, "", err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE orchestration_tasks SET state='running',result_json=NULL,updated_at=$1 WHERE task_scope_id=$2`, stamp, decision.TaskScopeID); err != nil {
		return spec, "", err
	}
	// A hardware bench's task: its run carries on in the new execution.
	return spec, executionID, benchTaskExecutionTx(ctx, tx, decision.TaskScopeID, executionID, decision.Reason)
}

func updateTaskState(ctx context.Context, tx *sql.Tx, taskScopeID, state string, result any) error {
	var body any
	if result != nil {
		encoded, err := json.Marshal(result)
		if err != nil {
			return err
		}
		body = string(encoded)
	}
	_, err := tx.ExecContext(ctx, `UPDATE orchestration_tasks SET state=$1,result_json=$2,updated_at=$3 WHERE task_scope_id=$4 AND (state!=$5 OR COALESCE(result_json,'')!=COALESCE($6,''))`, state, body, now(), taskScopeID, state, body)
	return err
}

func orchestrationDecisionKey(taskScopeID string, ordinal int, reason, trigger string) string {
	return "orchestration-v1-decision-" + stableDigest(fmt.Sprintf("%s\x00%d\x00%s\x00%s", taskScopeID, ordinal, reason, trigger))
}

func orchestrationClientRequestID(decisionKey string) string {
	return "orchestration-v1-" + stableDigest(decisionKey)
}

func stableDigest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func convertExclusive(values []orchestration.ExclusiveRequest) []ExclusiveRequest {
	result := make([]ExclusiveRequest, len(values))
	for i, value := range values {
		result[i] = ExclusiveRequest{Kind: value.Kind, Count: value.Count, Device: value.Device, SameNode: value.SameNode, MinTotalMemoryBytes: value.MinTotalMemoryBytes,
			MinObservedFreeMemoryBytes: value.MinObservedFreeMemoryBytes, OnExternalClaim: value.OnExternalClaim,
			OnUnattributedActivity: value.OnUnattributedActivity, OnStaleObservation: value.OnStaleObservation}
	}
	return result
}

// convertPorts are a task's published ports as an execution's.
func convertPorts(ports []orchestration.Port) []Port {
	var out []Port
	for _, p := range ports {
		out = append(out, Port{Container: p.Container, Host: p.Host})
	}
	return out
}

func convertCapacity(value orchestration.CapacityRequest) CapacityRequest {
	disks := make([]DiskRequest, len(value.Disks))
	for i, disk := range value.Disks {
		disks[i] = DiskRequest(disk)
	}
	return CapacityRequest{CPUMillis: value.CPUMillis, CPUMillisMin: value.CPUMillisMin, RAMBytes: value.RAMBytes, Strength: value.Strength, Disks: disks}
}

// gangRestartsInARow bounds the gang restarts of a task one after another.
const gangRestartsInARow = 3

// gangRestartsInARowTx counts the gang restarts the task's latest executions
// were, one after another.
func gangRestartsInARowTx(ctx context.Context, tx *sql.Tx, taskScopeID string) (int, error) {
	n, stop := 0, false
	err := eachRow(ctx, tx, `SELECT reason FROM orchestration_decisions WHERE task_scope_id=$1 ORDER BY execution_ordinal DESC LIMIT $2`,
		[]any{taskScopeID, gangRestartsInARow}, func(rows *sql.Rows) error {
			var reason string
			if err := rows.Scan(&reason); err != nil {
				return err
			}
			if reason != "gang_restart" {
				stop = true
			}
			if !stop {
				n++
			}
			return nil
		})
	return n, err
}
