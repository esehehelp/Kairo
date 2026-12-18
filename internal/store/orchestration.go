package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"kairo/internal/datainput"
	"kairo/internal/loader"
	"kairo/internal/machine"
	"kairo/internal/orchestration"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

type ProjectStatus struct {
	Name        string         `json:"name"`
	SpecDigests []string       `json:"spec_digests"`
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
	Paused     *TaskGate       `json:"paused,omitempty"`
}

type TaskExecution struct {
	Ordinal          int                              `json:"ordinal"`
	ExecutionID      string                           `json:"execution_id"`
	Reason           string                           `json:"reason"`
	State            string                           `json:"state"`
	ExitCode         *int                             `json:"exit_code,omitempty"`
	ExitSignal       *string                          `json:"exit_signal,omitempty"`
	TerminalCause    *string                          `json:"terminal_cause,omitempty"`
	AttemptID        *string                          `json:"attempt_id,omitempty"`
	ExecutorID       *string                          `json:"executor_id,omitempty"`
	SubmittedAt      string                           `json:"submitted_at,omitempty"`
	StartedAt        *string                          `json:"started_at,omitempty"`
	TerminalAt       *string                          `json:"terminal_at,omitempty"`
	AttemptStartedAt *string                          `json:"attempt_started_at,omitempty"`
	ExitedAt         *string                          `json:"exited_at,omitempty"`
	Progress         json.RawMessage                  `json:"progress,omitempty"`
	AdmissionWait    *string                          `json:"admission_wait,omitempty"`
	StreamEpochs     map[string]map[string]int64      `json:"stream_epochs,omitempty"`
	StreamSources    map[string][]loader.SourceStatus `json:"stream_sources,omitempty"`
}

type plannedOrchestrationDecision struct {
	DecisionKey string
	TaskScopeID string
	Ordinal     int
	Reason      string
	Spec        ExecutionSpec
	unreadable  error
}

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
	rerunOrdinal  *int
}

type ApplyResult struct {
	Idempotent   bool
	Created      []string
	Unchanged    int
	KeptDeclared []string
	Rebuilt      []string
	Warnings     []string
	OnFailure    []string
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

func applyProjectTx(ctx context.Context, tx *sql.Tx, spec orchestration.Validated) (ApplyResult, error) {
	if err := projectRemovingTx(ctx, tx, spec.Manifest.Project.Name); err != nil {
		return ApplyResult{}, err
	}
	projectScope, _, err := ensureScopeTx(ctx, tx, "project", nil, spec.Manifest.Project.Name)
	if err != nil {
		return ApplyResult{}, err
	}
	if err := checkObjectRawsTx(ctx, tx, projectScope.ID, spec.Manifest); err != nil {
		return ApplyResult{}, err
	}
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
	for name, id := range spec.Manifest.Snapshots {
		known, err := sourceKnownTx(ctx, tx, id)
		if err != nil {
			return ApplyResult{}, err
		}
		if !known {
			if err := refusePrunedSourceTx(ctx, tx, name, id); err != nil {
				return ApplyResult{}, err
			}
			continue
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO project_sources(project_scope_id,source_name,snapshot_id,applied_at) VALUES($1,$2,$3,$4)
			ON CONFLICT(project_scope_id,source_name) DO UPDATE SET snapshot_id=excluded.snapshot_id,applied_at=excluded.applied_at`, projectScope.ID, name, id, now()); err != nil {
			return ApplyResult{}, err
		}
	}

	elsewhere, err := tasksNamedElsewhereTx(ctx, tx, projectScope.ID, spec.Manifest.Tasks)
	if err != nil {
		return ApplyResult{}, err
	}
	var taken []string
	taskScopes := make(map[string]string, len(spec.Manifest.Tasks))
	for _, task := range spec.Manifest.Tasks {
		declared := spec.Manifest.DeclaredDigests[task.Name]
		var existingDigest, existingScopeID, existingSpec string
		var existingDeclared sql.NullString
		err = tx.QueryRowContext(ctx, `SELECT spec_digest,task_scope_id,declared_digest,spec_json FROM orchestration_tasks WHERE project_scope_id=$1 AND name=$2`, projectScope.ID, task.Name).
			Scan(&existingDigest, &existingScopeID, &existingDeclared, &existingSpec)
		if err == nil {
			taskScopes[task.Name] = existingScopeID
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
				if !existingDeclared.Valid && declared != "" {
					if _, err := tx.ExecContext(ctx, `UPDATE orchestration_tasks SET declared_digest=$1 WHERE task_scope_id=$2`, declared, existingScopeID); err != nil {
						return ApplyResult{}, err
					}
				}
				if err := rebuildIfChangedTx(ctx, tx, spec, task, existingScopeID, &applied); err != nil {
					return ApplyResult{}, err
				}
				continue
			}
			if existingDeclared.Valid && declared != "" && existingDeclared.String == declared {
				applied.Unchanged++
				applied.KeptDeclared = append(applied.KeptDeclared, task.Name)
				if err := rebuildIfChangedTx(ctx, tx, spec, task, existingScopeID, &applied); err != nil {
					return ApplyResult{}, err
				}
				continue
			}
			if body, ok, err := persistentPolicyChange(existingSpec, task.Policy, spec.TaskDigests[task.Name]); err != nil {
				return ApplyResult{}, err
			} else if ok {
				scopes, err := ensureScopePathTx(ctx, tx, ScopePath{Project: spec.Manifest.Project.Name, Queue: task.Queue, Task: task.Name})
				if err != nil {
					return ApplyResult{}, err
				}
				if existingScopeID != scopes.Task.ID {
					conflicts = append(conflicts, spec.Manifest.Project.Name+"/"+task.Name)
					continue
				}
				strong := task.Policy == orchestration.PolicyPersistentStrong
				if _, err := tx.ExecContext(ctx, `UPDATE orchestration_tasks SET policy_id=$1,spec_digest=$2,spec_json=$3,declared_digest=$4,updated_at=$5 WHERE task_scope_id=$6`,
					policyID(task.Policy), spec.TaskDigests[task.Name], string(body), nullable(declared), now(), existingScopeID); err != nil {
					return ApplyResult{}, err
				}
				if _, err := tx.ExecContext(ctx, `UPDATE execution_requests SET persistent_strong=$1 WHERE task_scope_id=$2 AND state<>'terminal'`,
					strong, existingScopeID); err != nil {
					return ApplyResult{}, err
				}
				if _, err := tx.ExecContext(ctx, `UPDATE orchestration_decisions SET execution_spec_json=jsonb_set(execution_spec_json::jsonb,'{persistent_strong}',to_jsonb($1::boolean),true)::text WHERE task_scope_id=$2 AND state='planned'`,
					strong, existingScopeID); err != nil {
					return ApplyResult{}, err
				}
				applied.Unchanged++
				continue
			}
			if body, ok, err := failurePolicyChange(existingSpec, task.Execution, spec.TaskDigests[task.Name]); err != nil {
				return ApplyResult{}, err
			} else if ok {
				scopes, err := ensureScopePathTx(ctx, tx, ScopePath{Project: spec.Manifest.Project.Name, Queue: task.Queue, Task: task.Name})
				if err != nil {
					return ApplyResult{}, err
				}
				if existingScopeID != scopes.Task.ID {
					conflicts = append(conflicts, spec.Manifest.Project.Name+"/"+task.Name)
					continue
				}
				if err := setTaskFailurePolicyTx(ctx, tx, existingScopeID, task.Execution, spec.TaskDigests[task.Name], body, declared); err != nil {
					return ApplyResult{}, err
				}
				applied.Unchanged++
				applied.OnFailure = append(applied.OnFailure, task.Name)
				continue
			}
			conflicts = append(conflicts, spec.Manifest.Project.Name+"/"+task.Name)
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return ApplyResult{}, err
		}
		if projects := elsewhere[task.Name]; len(projects) > 0 {
			taken = append(taken, fmt.Sprintf("%s (in %s)", task.Name, strings.Join(projects, ", ")))
			continue
		}
		for _, in := range task.Execution.Inputs {
			if in.Checkpoint == "" {
				continue
			}
			cp, err := data.CheckpointInputTx(ctx, tx, projectScope.ID, in)
			if err != nil {
				return ApplyResult{}, err
			}
			if cp.Problem != "" {
				return ApplyResult{}, fmt.Errorf("task %q input %q: %s", task.Name, in.Name, cp.Problem)
			}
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
		var image any
		if name := task.Execution.Image; name != "" {
			pin := spec.Manifest.ImagePins[name]
			if pin == "" {
				return ApplyResult{}, fmt.Errorf("task %q runs in image %q, of which this apply sent no digest (apply with a kairo that resolves them)", task.Name, name)
			}
			image = pin
		}
		var rebuildKey any
		if len(task.RebuildWhen) > 0 {
			key, err := rebuildKeyTx(ctx, tx, task, spec.Manifest.Snapshots[task.Execution.Source], spec.Manifest.ImagePins[task.Execution.Image])
			if err != nil {
				return ApplyResult{}, err
			}
			rebuildKey = key
		}
		stamp := now()
		if _, err = tx.ExecContext(ctx, `INSERT INTO orchestration_tasks(task_scope_id,project_scope_id,name,queue_name,policy_id,policy_version,spec_digest,spec_json,execution_template_json,state,created_at,updated_at,source_snapshot_id,image_ref,declared_digest) VALUES($1,$2,$3,$4,$5,1,$6,$7,$8,'pending',$9,$10,$11,$12,$13)`, scopes.Task.ID, projectScope.ID, task.Name, task.Queue, policyID(task.Policy), spec.TaskDigests[task.Name], string(taskBody), string(executionBody), stamp, stamp, snapshot, image, nullable(declared)); err != nil {
			return ApplyResult{}, err
		}
		if rebuildKey != nil {
			if _, err := tx.ExecContext(ctx, `UPDATE orchestration_tasks SET rebuild_key=$1 WHERE task_scope_id=$2`, rebuildKey, scopes.Task.ID); err != nil {
				return ApplyResult{}, err
			}
		}
		applied.Created = append(applied.Created, task.Name)
	}
	if len(conflicts) > 0 {
		return ApplyResult{}, fmt.Errorf("%w: %s", ErrOrchestrationConflict, strings.Join(conflicts, ", "))
	}
	if len(taken) > 0 {
		return ApplyResult{}, fmt.Errorf("%w: %s", ErrTaskNameTaken, strings.Join(taken, "; "))
	}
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
		if isPersistentPolicy(policy) {
			return ApplyResult{}, fmt.Errorf("depends on %s, a persistent task (%s@v1), which never succeeds", name, policy)
		}
		taskScopes[name] = scopeID
	}
	if len(unknown) > 0 {
		return ApplyResult{}, fmt.Errorf("depends on %s, which neither this file nor an earlier apply of project %s declares", strings.Join(unknown, ", "), spec.Manifest.Project.Name)
	}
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
	applied.Warnings = append(applied.Warnings, rebuildReaderWarnings(spec.Manifest)...)
	applied.Idempotent = inserted == 0 && len(applied.Rebuilt) == 0
	return applied, nil
}

func tasksNamedElsewhereTx(ctx context.Context, tx *sql.Tx, projectScopeID string, tasks []orchestration.Task) (map[string][]string, error) {
	names := make([]string, 0, len(tasks))
	for _, task := range tasks {
		names = append(names, task.Name)
	}
	elsewhere := map[string][]string{}
	if len(names) == 0 {
		return elsewhere, nil
	}
	err := eachRow(ctx, tx, `SELECT t.name,p.external_key FROM orchestration_tasks t JOIN coordination_scopes p ON p.id=t.project_scope_id
		WHERE t.name=ANY($1::text[]) AND t.project_scope_id<>$2 ORDER BY t.name,p.external_key`, []any{names, projectScopeID}, func(rows *sql.Rows) error {
		var name, project string
		if err := rows.Scan(&name, &project); err != nil {
			return err
		}
		elsewhere[name] = append(elsewhere[name], project)
		return nil
	})
	return elsewhere, err
}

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

func persistentPolicyChange(stored, targetPolicy, targetDigest string) ([]byte, bool, error) {
	if !orchestration.IsPersistentPolicy(targetPolicy) {
		return nil, false, nil
	}
	var task orchestration.Task
	if err := json.Unmarshal([]byte(stored), &task); err != nil {
		return nil, false, nil
	}
	if !orchestration.IsPersistentPolicy(task.Policy) || task.Policy == targetPolicy {
		return nil, false, nil
	}
	task.Policy = targetPolicy
	task.Execution.Priority = nil
	for _, read := range []orchestration.Execution{task.Execution, orchestration.Unplaced(task.Execution)} {
		task.Execution = read
		body, err := json.Marshal(task)
		if err != nil {
			return nil, false, err
		}
		if sum := sha256.Sum256(body); hex.EncodeToString(sum[:]) == targetDigest {
			return body, true, nil
		}
	}
	return nil, false, nil
}

func failurePolicyChange(stored string, target orchestration.Execution, targetDigest string) ([]byte, bool, error) {
	var task orchestration.Task
	if err := json.Unmarshal([]byte(stored), &task); err != nil {
		return nil, false, nil
	}
	if task.Execution.ContinueAfterFailure == target.ContinueAfterFailure && reflect.DeepEqual(task.Execution.OnFailure, target.OnFailure) {
		return nil, false, nil
	}
	task.Execution.Priority = nil
	for _, read := range []orchestration.Execution{task.Execution, orchestration.Unplaced(task.Execution)} {
		read.ContinueAfterFailure, read.OnFailure = target.ContinueAfterFailure, target.OnFailure
		task.Execution = read
		body, err := json.Marshal(task)
		if err != nil {
			return nil, false, err
		}
		if sum := sha256.Sum256(body); hex.EncodeToString(sum[:]) == targetDigest {
			return body, true, nil
		}
	}
	return nil, false, nil
}

func setTaskFailurePolicyTx(ctx context.Context, tx *sql.Tx, taskScopeID string, target orchestration.Execution, digest string, body []byte, declared string) error {
	var stored string
	if err := tx.QueryRowContext(ctx, `SELECT execution_template_json FROM orchestration_tasks WHERE task_scope_id=$1`, taskScopeID).Scan(&stored); err != nil {
		return err
	}
	template := map[string]json.RawMessage{}
	if err := json.Unmarshal([]byte(stored), &template); err != nil {
		return err
	}
	delete(template, "continue_after_failure")
	delete(template, "on_failure")
	if target.ContinueAfterFailure != 0 {
		template["continue_after_failure"], _ = json.Marshal(target.ContinueAfterFailure)
	}
	if target.OnFailure != nil {
		raw, err := json.Marshal(target.OnFailure)
		if err != nil {
			return err
		}
		template["on_failure"] = raw
	}
	updated, err := json.Marshal(template)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE orchestration_tasks SET spec_digest=$1,spec_json=$2,declared_digest=COALESCE($3,declared_digest),execution_template_json=$4,updated_at=$5 WHERE task_scope_id=$6`,
		digest, string(body), nullable(declared), string(updated), now(), taskScopeID); err != nil {
		return err
	}
	return appendCoordinationEventTx(ctx, tx, "task_failure_policy_changed", nil, "task", taskScopeID, nil, map[string]any{"continue_after_failure": target.ContinueAfterFailure, "on_failure": target.OnFailure})
}

func (s *Store) ReconcileProjectTasks(ctx context.Context) error {
	if run, err := s.tasksDue(ctx); err != nil || !run {
		return err
	}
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
	}{{"ordering input fetches", s.OrderInputFetches}, {"reconciling output landings", s.ReconcileOutputLandings}, {"ordering regenerations", s.OrderRegenerations}, {"dropping checkpoints", s.DropCheckpoints}} {
		if err := step.run(dbtx.WithHolder(ctx, "project tasks: "+step.name)); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", step.name, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Store) tasksDue(ctx context.Context) (bool, error) {
	if s.passThrottle <= 0 {
		return true, nil
	}
	event, err := s.lastEvent(ctx)
	if err != nil {
		return false, err
	}
	if event == s.tasksEvent.Load() && time.Since(time.Unix(0, s.lastTasks.Load())) < max(s.passThrottle, idlePassInterval) {
		return false, nil
	}
	s.tasksEvent.Store(event)
	s.lastTasks.Store(time.Now().UnixNano())
	return true, nil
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

func planProjectTask(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow) error {
	if task.policyID != policyRunToCompletion && !isPersistentPolicy(task.policyID) || task.policyVersion != 1 {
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
	if current.AttemptID == nil && current.TerminalCause != nil && *current.TerminalCause == "withdrawn_before_start" {
		if err := updateTaskState(ctx, tx, task.taskScopeID, "cancelled", map[string]any{"reason": "withdrawn before start", "execution_id": current.ExecutionID}); err != nil {
			return err
		}
		return nil
	}
	if isPersistentPolicy(task.policyID) {
		return planPersistentTask(ctx, tx, task, current)
	}
	if current.AttemptID == nil {
		if err := updateTaskState(ctx, tx, task.taskScopeID, "failed", map[string]any{"reason": "execution terminal before attempt", "execution_id": current.ExecutionID, "terminal_cause": current.TerminalCause}); err != nil {
			return err
		}
		return nil
	}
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
	if !gang.gang {
		restarted, err := restartLostBeforeStartTx(ctx, tx, task, current)
		if err != nil || restarted {
			return err
		}
	}
	if !gang.gang && current.TerminalCause != nil && *current.TerminalCause == "executor_identity_lost" {
		var template orchestration.Execution
		if err := json.Unmarshal([]byte(task.template), &template); err != nil {
			return updateTaskState(ctx, tx, task.taskScopeID, "blocked", map[string]any{"reason": "the task's stored execution cannot be read: " + err.Error()})
		}
		goes := false
		if !template.ContinueAfterLoss && template.Preemptible && current.AttemptID != nil {
			var err error
			if goes, err = attemptOnNodeThatComesAndGoesTx(ctx, tx, *current.AttemptID); err != nil {
				return err
			}
		}
		if template.ContinueAfterLoss || goes {
			if (current.AttemptState != nil && *current.AttemptState == "lost") || (current.LeaseState != nil && *current.LeaseState != "released") {
				if err := updateTaskState(ctx, tx, task.taskScopeID, "running", map[string]any{"reason": "attempt identity lost: goes on from its latest checkpoint once its lease is released", "execution_id": current.ExecutionID, "attempt_id": current.AttemptID}); err != nil {
					return err
				}
				return nil
			}
			checkpoint, found, err := sinceStartCheckpointTx(ctx, tx, task.taskScopeID)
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
	suspended := err == nil
	notContinued := ""
	if !suspended && ramExceeded(current) && !gang.gang {
		return restartAfterOOMTx(ctx, tx, task, current)
	}
	if !gang.gang {
		restarted, err := restartNotStartedTx(ctx, tx, task, current)
		if err != nil || restarted {
			return err
		}
		continued, why, err := continueAfterFailureTx(ctx, tx, task, current)
		if err != nil || continued {
			return err
		}
		notContinued = why
		if !suspended && (why == "" || !declaresOnFailure(task)) {
			if restarted, err = restartTryAgainTx(ctx, tx, task, current); err != nil || restarted {
				return err
			}
		}
	}
	if suspended {
		return updateTaskState(ctx, tx, task.taskScopeID, "failed", map[string]any{"reason": "suspend did not publish a continuation", "execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "command_id": commandID, "origin": commandOrigin, "command_state": commandState})
	}
	result := map[string]any{"reason": "nonzero or signaled exit", "execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "exit_code": current.ExitCode, "exit_signal": current.ExitSignal}
	if notContinued != "" {
		result["not_continued"] = notContinued
	}
	if err := updateTaskState(ctx, tx, task.taskScopeID, "failed", result); err != nil {
		return err
	}
	return nil
}

func taskFailurePolicy(template orchestration.Execution) (orchestration.OnFailure, bool) {
	if template.OnFailure != nil {
		p := *template.OnFailure
		if p.MaxWithoutProgress == 0 {
			p.MaxWithoutProgress = orchestration.DefaultMaxWithoutProgress
		}
		return p, true
	}
	if template.ContinueAfterFailure > 0 {
		return orchestration.OnFailure{MaxWithoutProgress: template.ContinueAfterFailure}, true
	}
	return orchestration.OnFailure{}, false
}

func declaresOnFailure(task orchestrationTaskRow) bool {
	var template orchestration.Execution
	return json.Unmarshal([]byte(task.template), &template) == nil && template.OnFailure != nil
}

func failureDeclined(p orchestration.OnFailure, current currentTaskExecution) string {
	if current.ExitCode == nil || *current.ExitCode == 0 {
		if len(p.ExitCodes) > 0 {
			return "it ended without an exit code, and on_failure goes on only after the exit codes it names"
		}
		return ""
	}
	code := *current.ExitCode
	if slices.Contains(p.IgnoreExitCodes, code) {
		return fmt.Sprintf("exit code %d is one on_failure ends failed after (ignore_exit_codes)", code)
	}
	if len(p.ExitCodes) > 0 && !slices.Contains(p.ExitCodes, code) {
		return fmt.Sprintf("exit code %d is not one on_failure goes on after (exit_codes)", code)
	}
	return ""
}

func failureBackoff(p orchestration.OnFailure, inARow int) time.Duration {
	backoff, most := p.Delays()
	if backoff <= 0 {
		return 0
	}
	delay := backoff
	for range inARow {
		if delay >= most {
			break
		}
		delay *= 2
	}
	return min(delay, most)
}

func continueAfterFailureTx(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, current currentTaskExecution) (bool, string, error) {
	var template orchestration.Execution
	if err := json.Unmarshal([]byte(task.template), &template); err != nil {
		return false, "", nil
	}
	policy, declared := taskFailurePolicy(template)
	most := policy.MaxWithoutProgress
	if !declared && exitedTryAgain(current) {
		most = tryAgainsInARow
	}
	if most <= 0 {
		return false, "", nil
	}
	if why := failureDeclined(policy, current); why != "" {
		return false, why, nil
	}
	checkpoint, found, err := sinceStartCheckpointTx(ctx, tx, task.taskScopeID)
	if err != nil || !found {
		if declared && err == nil {
			return false, "no checkpoint was published to go on from", nil
		}
		return false, "", err
	}
	stuck, counting := 0, true
	err = eachRow(ctx, tx, `SELECT o.reason,COALESCE(d.trigger_json::jsonb->>'continuation_ref','') FROM orchestration_task_executions o
		LEFT JOIN orchestration_decisions d ON d.task_scope_id=o.task_scope_id AND d.execution_ordinal=o.execution_ordinal
		WHERE o.task_scope_id=$1 AND o.execution_ordinal<=$2 ORDER BY o.execution_ordinal DESC`, []any{task.taskScopeID, current.Ordinal}, func(rows *sql.Rows) error {
		var reason, ref string
		if err := rows.Scan(&reason, &ref); err != nil {
			return err
		}
		counting = counting && reason == "failure_continuation" && ref == checkpoint.ref
		if counting {
			stuck++
		}
		return nil
	})
	if err != nil {
		return false, "", err
	}
	if stuck >= most {
		return false, fmt.Sprintf("%d failures in a row without a newer checkpoint", stuck+1), nil
	}
	if policy.MaxTotal > 0 {
		var total int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM orchestration_task_executions WHERE task_scope_id=$1 AND reason='failure_continuation'
			AND execution_ordinal>COALESCE((SELECT max(execution_ordinal) FROM orchestration_task_executions WHERE task_scope_id=$1 AND reason IN('initial','rerun')),-1)`, task.taskScopeID).Scan(&total); err != nil {
			return false, "", err
		}
		if total >= policy.MaxTotal {
			return false, fmt.Sprintf("%d failures in all, on_failure's max_total", total+1), nil
		}
	}
	trigger := map[string]any{"predecessor_execution_id": current.ExecutionID, "attempt_id": *current.AttemptID, "origin": "attempt_failed", "command_id": checkpoint.commandID,
		"continuation_ref": checkpoint.ref, "node": checkpoint.node, "exit_code": current.ExitCode, "exit_signal": current.ExitSignal, "failures_without_progress": stuck + 1}
	if delay := failureBackoff(policy, stuck); delay > 0 {
		trigger["not_before"] = time.Now().UTC().Add(delay).Format(time.RFC3339)
	}
	return true, "", planOrBlock(ctx, tx, task, current.Ordinal+1, "failure_continuation", trigger, &checkpoint.ref)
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

type taskCheckpoint struct {
	commandID, ref, node  string
	droppedAt, dropReason sql.NullString
}

const sinceTaskStart = ` AND (te.execution_ordinal>=COALESCE((SELECT max(s.execution_ordinal) FROM orchestration_task_executions s WHERE s.task_scope_id=$1 AND s.reason IN('initial','rerun')),0)
	OR c.id=(SELECT r.checkpoint_command_id FROM orchestration_task_reruns r WHERE r.task_scope_id=$1
		AND r.execution_ordinal=(SELECT max(s.execution_ordinal) FROM orchestration_task_executions s WHERE s.task_scope_id=$1 AND s.reason IN('initial','rerun'))))`

func sinceStartCheckpointTx(ctx context.Context, q queryer, taskScopeID string) (taskCheckpoint, bool, error) {
	return checkpointOfTaskTx(ctx, q, taskScopeID, "", true)
}

func taskCheckpointTx(ctx context.Context, q queryer, taskScopeID, commandID string) (taskCheckpoint, bool, error) {
	return checkpointOfTaskTx(ctx, q, taskScopeID, commandID, false)
}

func checkpointOfTaskTx(ctx context.Context, q queryer, taskScopeID, commandID string, sinceStart bool) (taskCheckpoint, bool, error) {
	query := `SELECT c.id,c.payload_json::jsonb->>'continuation_ref',x.node_id,c.dropped_at,c.drop_reason FROM commands c
		JOIN orchestration_task_executions te ON te.execution_id=c.execution_id
		JOIN attempts a ON a.id=c.attempt_id JOIN executors x ON x.id=a.executor_id
		WHERE te.task_scope_id=$1 AND c.state='checkpointed' AND COALESCE(c.payload_json::jsonb->>'continuation_ref','')<>''`
	args := []any{taskScopeID}
	if commandID != "" {
		query += ` AND c.id=$2`
		args = append(args, commandID)
	} else {
		query += ` AND c.dropped_at IS NULL`
	}
	if sinceStart {
		query += sinceTaskStart
	}
	query += ` ORDER BY c.updated_at::timestamptz DESC,c.id DESC LIMIT 1`
	var cp taskCheckpoint
	err := q.QueryRowContext(ctx, query, args...).Scan(&cp.commandID, &cp.ref, &cp.node, &cp.droppedAt, &cp.dropReason)
	if errors.Is(err, sql.ErrNoRows) {
		return taskCheckpoint{}, false, nil
	}
	return cp, err == nil, err
}

func planTaskExecution(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, ordinal int, reason string, trigger map[string]any, continuation *string) error {
	_, err := planTaskExecutionDecision(ctx, tx, task, ordinal, reason, trigger, continuation)
	return err
}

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
	if after, _ := trigger["not_before"].(string); after != "" && reason == "failure_continuation" && laterInstant(after, spec.NotBefore) {
		if spec.StartBy != "" && laterInstant(after, spec.StartBy) {
			after = spec.StartBy
		}
		spec.NotBefore = after
	}
	spec.Persistent = isPersistentPolicy(task.policyID)
	spec.PersistentStrong = task.policyID == policyPersistentStrong
	if err != nil {
		return plannedOrchestrationDecision{}, err
	}
	if slices.ContainsFunc(spec.Inputs, func(in datainput.Input) bool { return in.Checkpoint == datainput.LatestCheckpoint }) {
		var projectScopeID string
		if err := tx.QueryRowContext(ctx, `SELECT project_scope_id FROM orchestration_tasks WHERE task_scope_id=$1`, task.taskScopeID).Scan(&projectScopeID); err != nil {
			return plannedOrchestrationDecision{}, err
		}
		if spec.Inputs, err = data.FixCheckpointInputsTx(ctx, tx, projectScopeID, spec.Inputs); err != nil {
			return plannedOrchestrationDecision{}, err
		}
	}
	if spec.SourceSnapshot, err = taskSourceTx(ctx, tx, task.taskScopeID); err != nil {
		return plannedOrchestrationDecision{}, err
	}
	if spec.Image, err = taskImageTx(ctx, tx, task.taskScopeID); err != nil {
		return plannedOrchestrationDecision{}, err
	}
	if id, _ := trigger["command_id"].(string); continuation != nil && id != "" {
		spec.InputCheckpointCommand = id
	}
	stages := ""
	if len(spec.Streams) > 0 && spec.InputCheckpointCommand != "" {
		read, err := checkpointStreamsTx(ctx, tx, spec.InputCheckpointCommand)
		if err != nil {
			return plannedOrchestrationDecision{}, err
		}
		kept := map[string]int{}
		for name, d := range read {
			kept[name] = max(d.Order, loader.FileOrder)
		}
		spec.Streams = streamsInOrder(spec.Streams, kept)
		for _, d := range spec.Streams {
			if was, ok := read[d.Name]; ok && !orchestration.SameReading(was, d) {
				return plannedOrchestrationDecision{}, unrunnableTask{fmt.Sprintf("stream %s goes on from checkpoint %s, whose run read it as declared otherwise (its sources, files, weights, shuffle, epochs and stages are to be the same): declare it as it was, or run the task afresh", d.Name, spec.InputCheckpointCommand)}
			}
		}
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
	} else if pred, _ := trigger["predecessor_execution_id"].(string); pred != "" && keepsPredecessorSource(reason) {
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
	if id, _ := trigger["source_snapshot_id"].(string); reason == "rerun" && id != "" {
		spec.SourceSnapshot = id
	}
	if spec.InputCheckpointCommand == "" && len(template.StreamStarts) > 0 {
		if stages, err = planStreamStartsTx(ctx, tx, &spec, template.StreamStarts); err != nil {
			return plannedOrchestrationDecision{}, err
		}
	}
	if stages != "" && stages != spec.SourceSnapshot {
		spec.StreamSnapshot = stages
	}
	for _, id := range []string{spec.SourceSnapshot, spec.StreamSnapshot} {
		if id == "" {
			continue
		}
		var pruned sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT pruned_at FROM source_snapshots WHERE id=$1`, id).Scan(&pruned); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return plannedOrchestrationDecision{}, err
		}
		if pruned.Valid {
			return plannedOrchestrationDecision{}, unrunnableTask{reason: fmt.Sprintf("its code snapshot %s was removed at %s, older than %s and used by no live task: send it again (kairo project apply) and rerun the task, or rerun it with a newer source", id, pruned.String, formatAbout(SourceRetention))}
		}
	}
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
	if reason == "loss_continuation" || reason == "failure_continuation" {
		node, _ := trigger["node"].(string)
		if pred, _ := trigger["predecessor_execution_id"].(string); pred != "" {
			if home, ok, err := predecessorOutputHomeTx(ctx, tx, pred); err != nil {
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
	if pred, _ := trigger["predecessor_execution_id"].(string); reason == "continuation" && pred != "" && spec.Gang == nil && spec.Store == "" && len(spec.Inputs) > 0 && selectors.Node(string(spec.ExecutorSelector)) == "" {
		if home, ok, err := predecessorOutputHomeTx(ctx, tx, pred); err != nil {
			return plannedOrchestrationDecision{}, err
		} else if ok {
			if err = pinNodeSpec(&spec, home.NodeID); err != nil {
				return plannedOrchestrationDecision{}, err
			}
			spec.NodeFromInputs = true
		}
	}
	if err = applyGangContinuation(&spec, trigger); err != nil {
		return plannedOrchestrationDecision{}, err
	}
	if err = pinInputNodeTx(ctx, tx, task.project, &spec); err != nil {
		return plannedOrchestrationDecision{}, err
	}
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

func predecessorOutputHomeTx(ctx context.Context, tx *sql.Tx, predecessor string) (data.OutputHome, bool, error) {
	runID, err := data.RunIDTx(ctx, tx, predecessor)
	if err != nil {
		return data.OutputHome{}, false, err
	}
	declared, err := data.DeclaredStores(ctx, tx)
	if err != nil {
		return data.OutputHome{}, false, err
	}
	return data.RunOutputHomeTx(ctx, tx, declared, runID)
}

type unrunnableTask struct{ reason string }

func (e unrunnableTask) Error() string { return e.reason }

func keepsPredecessorSource(reason string) bool {
	switch reason {
	case "continuation", "loss_continuation", "failure_continuation", "persistent_restart", "quarantine_restart", "gang_restart", "launch_restart":
		return true
	}
	return false
}

func planOrBlock(ctx context.Context, tx *sql.Tx, task orchestrationTaskRow, ordinal int, reason string, trigger map[string]any, continuation *string) error {
	err := planTaskExecution(ctx, tx, task, ordinal, reason, trigger, continuation)
	var u unrunnableTask
	if errors.As(err, &u) {
		return updateTaskState(ctx, tx, task.taskScopeID, "blocked", map[string]any{"reason": u.reason})
	}
	return err
}

func streamsInOrder(decls []orchestration.StreamDecl, kept map[string]int) []orchestration.StreamDecl {
	if len(decls) == 0 {
		return nil
	}
	out := make([]orchestration.StreamDecl, len(decls))
	for i, d := range decls {
		d.Order = loader.LatestOrder
		if order, ok := kept[d.Name]; ok {
			d.Order = order
		}
		out[i] = d
	}
	return out
}

func planStreamStartsTx(ctx context.Context, tx *sql.Tx, spec *ExecutionSpec, starts map[string]string) (string, error) {
	stages, stagesFrom := "", ""
	for _, name := range slices.Sorted(maps.Keys(starts)) {
		input := starts[name]
		at := slices.IndexFunc(spec.Streams, func(d orchestration.StreamDecl) bool { return d.Name == name })
		in := slices.IndexFunc(spec.Inputs, func(i datainput.Input) bool { return i.Name == input })
		if at < 0 || in < 0 || spec.Inputs[in].Task == "" {
			return "", unrunnableTask{fmt.Sprintf("stream %s starts at the checkpoint of input %s, which is no input of the task reading a task's checkpoint", name, input)}
		}
		task, commandID := spec.Inputs[in].Task, spec.Inputs[in].Checkpoint
		if commandID == datainput.LatestCheckpoint {
			return "", unrunnableTask{fmt.Sprintf("stream %s starts at the checkpoint of input %s, and task %s has no checkpoint with a snapshot yet", name, input, task)}
		}
		var payload, streams, source, streamSnapshot string
		err := tx.QueryRowContext(ctx, `SELECT c.payload_json,COALESCE(e.streams_json,''),COALESCE(e.source_snapshot_id,''),COALESCE(e.stream_snapshot_id,'')
			FROM commands c JOIN execution_requests e ON e.id=c.execution_id
			JOIN orchestration_task_executions te ON te.execution_id=c.execution_id JOIN orchestration_tasks t ON t.task_scope_id=te.task_scope_id
			JOIN coordination_scopes p ON p.id=t.project_scope_id
			WHERE c.id=$1 AND c.state='checkpointed' AND t.name=$2 AND p.kind='project' AND p.external_key=$3`, commandID, task, spec.Scope.Project).Scan(&payload, &streams, &source, &streamSnapshot)
		if errors.Is(err, sql.ErrNoRows) {
			return "", unrunnableTask{fmt.Sprintf("stream %s starts at checkpoint %s of input %s, which is no checkpoint of task %s", name, commandID, input, task)}
		}
		if err != nil {
			return "", err
		}
		var read []orchestration.StreamDecl
		if streams != "" {
			if err := json.Unmarshal([]byte(streams), &read); err != nil {
				return "", fmt.Errorf("streams of the execution checkpoint %s is of: %w", commandID, err)
			}
		}
		was := slices.IndexFunc(read, func(d orchestration.StreamDecl) bool { return d.Name == name })
		switch {
		case was < 0:
			return "", unrunnableTask{fmt.Sprintf("stream %s starts at checkpoint %s of task %s, whose execution read no stream %s", name, commandID, task, name)}
		case !orchestration.SameReading(read[was], spec.Streams[at]):
			return "", unrunnableTask{fmt.Sprintf("stream %s starts at checkpoint %s of task %s, which read it as declared otherwise (its sources, files, weights, shuffle, epochs and stages are to be the same)", name, commandID, task)}
		}
		if _, err := data.StreamStart(spec.Streams[at], []byte(payload)); err != nil {
			return "", unrunnableTask{fmt.Sprintf("stream %s cannot start at checkpoint %s of task %s: %v", name, commandID, task, err)}
		}
		spec.Streams[at].Order = max(read[was].Order, loader.FileOrder)
		spec.Streams[at].StartCheckpoint = commandID
		if len(spec.Streams[at].Stream.Stages) == 0 {
			continue
		}
		ran := source
		if streamSnapshot != "" {
			ran = streamSnapshot
		}
		if stages != "" && ran != stages {
			return "", unrunnableTask{fmt.Sprintf("streams %s and %s start at checkpoints whose stages ran on other snapshots (%s, %s): one execution runs its stages on one", stagesFrom, name, stages, ran)}
		}
		stages, stagesFrom = ran, name
	}
	return stages, nil
}

func checkpointStreamsTx(ctx context.Context, tx *sql.Tx, commandID string) (map[string]orchestration.StreamDecl, error) {
	var body sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT e.streams_json FROM commands c JOIN execution_requests e ON e.id=c.execution_id WHERE c.id=$1`, commandID).Scan(&body); err != nil {
		return nil, err
	}
	read := map[string]orchestration.StreamDecl{}
	if !body.Valid {
		return read, nil
	}
	var decls []orchestration.StreamDecl
	if err := json.Unmarshal([]byte(body.String), &decls); err != nil {
		return nil, fmt.Errorf("streams of the execution checkpoint %s is of: %w", commandID, err)
	}
	for _, d := range decls {
		read[d.Name] = d
	}
	return read, nil
}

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
		DurableOutputs:       template.DurableOutputs,
		NotBefore:            string(template.NotBefore),
		FinishBy:             string(template.FinishBy),
		Streams:              streamsInOrder(template.StreamDecls, nil),
		Secrets:              template.Secrets,
	}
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

func (s *Store) submitOrchestrationDecision(ctx context.Context, decision plannedOrchestrationDecision) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	spec, _, err := submitOrchestrationDecisionTx(ctx, tx, decision)
	var invalid invalidDecision
	if errors.As(err, &invalid) {
		err = abandonInvalidDecisionTx(ctx, tx, decision, invalid)
	} else if err == nil && (spec.InputCheckpointCommand != "" || spec.Gang != nil) {
		var declared []machine.Store
		if declared, err = data.DeclaredStores(ctx, tx); err == nil {
			err = data.OrderCheckpointLandingsTx(ctx, tx, declared)
		}
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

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
	for _, snapshot := range []string{spec.SourceSnapshot, spec.StreamSnapshot} {
		if snapshot == "" {
			continue
		}
		gone, err := snapshotGoneTx(ctx, tx, snapshot)
		if err != nil {
			return spec, "", err
		}
		if gone != "" {
			return spec, "", invalidDecision{errors.New(gone)}
		}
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
			MinObservedFreeMemoryBytes: value.MinObservedFreeMemoryBytes, MinComputeCapability: value.MinComputeCapability, OnExternalClaim: value.OnExternalClaim,
			OnUnattributedActivity: value.OnUnattributedActivity, OnStaleObservation: value.OnStaleObservation}
	}
	return result
}

func convertPorts(ports []orchestration.Port) []Port {
	var out []Port
	for _, p := range ports {
		out = append(out, Port{Container: p.Container, Host: p.Host, Allow: p.Allow})
	}
	return out
}

func convertCapacity(value orchestration.CapacityRequest) CapacityRequest {
	disks := make([]DiskRequest, len(value.Disks))
	for i, disk := range value.Disks {
		disks[i] = DiskRequest(disk)
	}
	return CapacityRequest{Strength: value.Strength, Disks: disks}
}

const gangRestartsInARow = 3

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

func laterInstant(a, b string) bool {
	ta, err := time.Parse(time.RFC3339Nano, a)
	if err != nil {
		return false
	}
	tb, err := time.Parse(time.RFC3339Nano, b)
	return err != nil || ta.After(tb)
}
