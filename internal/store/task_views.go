package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"kairo/internal/loader"
	"kairo/internal/orchestration"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
)

var TaskStates = []string{"pending", "running", "succeeded", "failed", "blocked", "stopped", "cancelled"}

type TaskFilter struct {
	Names  []string
	Prefix string
	States []string
	Live   bool
	Since  time.Time
}

func (f TaskFilter) validate() error {
	for _, state := range f.States {
		if !stringIn(state, TaskStates...) {
			return fmt.Errorf("unknown task state %q (want one of %s)", state, strings.Join(TaskStates, ", "))
		}
	}
	return nil
}

func (f TaskFilter) where(projectID string) (string, []any) {
	var conditions []string
	args := []any{projectID}
	if len(f.Names) > 0 {
		conditions = append(conditions, `o.name=ANY(`+bind(&args, f.Names)+`::text[])`)
	}
	if f.Prefix != "" {
		conditions = append(conditions, `substr(o.name,1,`+bind(&args, utf8.RuneCountInString(f.Prefix))+`)=`+bind(&args, f.Prefix))
	}
	if len(f.States) > 0 {
		conditions = append(conditions, `o.state=ANY(`+bind(&args, f.States)+`::text[])`)
	}
	if f.Live {
		conditions = append(conditions, `o.state IN('pending','running')`)
	}
	if !f.Since.IsZero() {
		conditions = append(conditions, `o.updated_at::timestamptz>=`+bind(&args, f.Since.UTC().Format(time.RFC3339Nano))+`::timestamptz`)
	}
	if len(conditions) == 0 {
		return "", args
	}
	return ` AND ` + strings.Join(conditions, ` AND `), args
}

const gateCloserColumns = `(SELECT p.actor FROM pause_operations p WHERE g.state='closed' AND p.scope_id=g.scope_id AND p.scope_generation=g.generation ORDER BY p.created_at,p.id LIMIT 1),
 (SELECT p.created_at FROM pause_operations p WHERE g.state='closed' AND p.scope_id=g.scope_id AND p.scope_generation=g.generation ORDER BY p.created_at,p.id LIMIT 1)`

const latestLeaseJoin = ` LEFT JOIN leases l ON l.id=(SELECT id FROM leases WHERE execution_id=e.id ORDER BY created_at DESC LIMIT 1)`

const taskExecutionColumns = `te.execution_ordinal,te.execution_id,te.reason,e.state,e.terminal_cause,a.exit_code,a.exit_signal,a.id,
 COALESCE(a.executor_id,l.executor_id),
 e.submitted_at,e.started_at,e.terminal_at,a.started_at,a.exited_at,
 a.progress_json,
 (SELECT w.reason_code FROM admission_waits w WHERE w.execution_id=e.id AND e.state='waiting')`

func scanTaskExecution(rows *sql.Rows, extra ...any) (TaskExecution, error) {
	var v TaskExecution
	var progress sql.NullString
	dest := append(extra, &v.Ordinal, &v.ExecutionID, &v.Reason, &v.State, &v.TerminalCause, &v.ExitCode, &v.ExitSignal, &v.AttemptID, &v.ExecutorID, &v.SubmittedAt, &v.StartedAt, &v.TerminalAt, &v.AttemptStartedAt, &v.ExitedAt, &progress, &v.AdmissionWait)
	if err := rows.Scan(dest...); err != nil {
		return TaskExecution{}, err
	}
	if progress.Valid {
		if summary := progressSummary(progress.String); summary != nil && string(summary) != "{}" {
			v.Progress = summary
		}
	}
	return v, nil
}

func progressSummary(progress string) json.RawMessage {
	if !json.Valid([]byte(progress)) {
		return nil
	}
	members, ok := jsonObject([]byte(progress))
	if !ok {
		return json.RawMessage(progress)
	}
	kept := members[:0]
	for _, m := range members {
		if m.key != "detail" {
			kept = append(kept, m)
		}
	}
	return writeJSONObject(kept)
}

func eachRow(ctx context.Context, q queryer, query string, args []any, scan func(*sql.Rows) error) error {
	return dbtx.EachRow(ctx, q, query, args, scan)
}

func (s *Store) GetProjectStatus(ctx context.Context, project string) (ProjectStatus, error) {
	return s.QueryProjectStatus(ctx, project, TaskFilter{})
}

func (s *Store) QueryProjectStatus(ctx context.Context, project string, filter TaskFilter) (ProjectStatus, error) {
	if err := filter.validate(); err != nil {
		return ProjectStatus{}, err
	}
	scopes, err := s.GetScopeByPath(ctx, ScopePath{Project: project})
	if err != nil {
		return ProjectStatus{}, err
	}
	projectID := scopes.Project.ID
	status := ProjectStatus{Name: project, SpecDigests: []string{}, StateCounts: map[string]int{}}
	err = eachRow(ctx, s.db, `SELECT spec_digest FROM project_declarations WHERE project_scope_id=$1 ORDER BY applied_at,spec_digest`, []any{projectID}, func(rows *sql.Rows) error {
		var digest string
		if err := rows.Scan(&digest); err != nil {
			return err
		}
		status.SpecDigests = append(status.SpecDigests, digest)
		return nil
	})
	if err != nil {
		return ProjectStatus{}, err
	}
	if len(status.SpecDigests) == 0 {
		return ProjectStatus{}, ErrNotFound
	}
	err = eachRow(ctx, s.db, `SELECT state,COUNT(*) FROM orchestration_tasks WHERE project_scope_id=$1 GROUP BY state`, []any{projectID}, func(rows *sql.Rows) error {
		var state string
		var n int
		if err := rows.Scan(&state, &n); err != nil {
			return err
		}
		status.StateCounts[state] = n
		return nil
	})
	if err != nil {
		return ProjectStatus{}, err
	}
	if status.Tasks, err = s.taskStatuses(ctx, projectID, filter); err != nil {
		return ProjectStatus{}, err
	}
	return status, nil
}

func (s *Store) taskStatuses(ctx context.Context, projectID string, filter TaskFilter) ([]TaskStatus, error) {
	where, args := filter.where(projectID)
	tasks := []TaskStatus{}
	index := map[string]int{}
	err := eachRow(ctx, s.db, `SELECT o.task_scope_id,o.name,o.queue_name,o.policy_id,o.policy_version,o.state,o.spec_digest,o.result_json,o.created_at,o.updated_at FROM orchestration_tasks o WHERE o.project_scope_id=$1`+where+` ORDER BY o.name`, args, func(rows *sql.Rows) error {
		var task TaskStatus
		var scopeID, policyID string
		var policyVersion int
		var result sql.NullString
		if err := rows.Scan(&scopeID, &task.Name, &task.Queue, &policyID, &policyVersion, &task.State, &task.SpecDigest, &result, &task.CreatedAt, &task.UpdatedAt); err != nil {
			return err
		}
		task.Policy = fmt.Sprintf("%s@v%d", policyID, policyVersion)
		task.DependsOn, task.Executions = []string{}, []TaskExecution{}
		if result.Valid {
			task.Result = json.RawMessage(result.String)
		}
		index[scopeID] = len(tasks)
		tasks = append(tasks, task)
		return nil
	})
	if err != nil || len(tasks) == 0 {
		return tasks, err
	}
	err = eachRow(ctx, s.db, `SELECT d.task_scope_id,t.name FROM orchestration_tasks o JOIN orchestration_task_dependencies d ON d.task_scope_id=o.task_scope_id JOIN orchestration_tasks t ON t.task_scope_id=d.dependency_task_scope_id WHERE o.project_scope_id=$1`+where+` ORDER BY t.name`, args, func(rows *sql.Rows) error {
		var scopeID, name string
		if err := rows.Scan(&scopeID, &name); err != nil {
			return err
		}
		if i, ok := index[scopeID]; ok {
			tasks[i].DependsOn = append(tasks[i].DependsOn, name)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = eachRow(ctx, s.db, `SELECT o.task_scope_id,s.kind,`+gateCloserColumns+` FROM orchestration_tasks o JOIN coordination_scopes ts ON ts.id=o.task_scope_id
		JOIN coordination_scopes s ON s.id IN(o.project_scope_id,ts.parent_id,o.task_scope_id) JOIN admission_gates g ON g.scope_id=s.id AND g.state='closed'
		WHERE o.project_scope_id=$1 AND o.state IN('pending','running')`+where+` ORDER BY o.task_scope_id,CASE s.kind WHEN 'project' THEN 0 WHEN 'queue' THEN 1 ELSE 2 END`, args, func(rows *sql.Rows) error {
		var scopeID string
		gate := TaskGate{State: "closed"}
		var closedBy, closedAt sql.NullString
		if err := rows.Scan(&scopeID, &gate.Scope, &closedBy, &closedAt); err != nil {
			return err
		}
		gate.ClosedBy, gate.ClosedAt = closedBy.String, closedAt.String
		if i, ok := index[scopeID]; ok {
			tasks[i].Paused = &gate
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = eachRow(ctx, s.db, `SELECT te.task_scope_id,`+taskExecutionColumns+` FROM orchestration_tasks o JOIN orchestration_task_executions te ON te.task_scope_id=o.task_scope_id JOIN execution_requests e ON e.id=te.execution_id LEFT JOIN attempts a ON a.execution_id=e.id`+latestLeaseJoin+` WHERE o.project_scope_id=$1`+where+` ORDER BY te.task_scope_id,te.execution_ordinal`, args, func(rows *sql.Rows) error {
		var scopeID string
		execution, err := scanTaskExecution(rows, &scopeID)
		if err != nil {
			return err
		}
		if i, ok := index[scopeID]; ok {
			tasks[i].Executions = append(tasks[i].Executions, execution)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := s.runningStreamEpochs(ctx, tasks, index, where, args); err != nil {
		return nil, err
	}
	return tasks, nil
}

func (s *Store) runningStreamEpochs(ctx context.Context, tasks []TaskStatus, index map[string]int, where string, args []any) error {
	return eachRow(ctx, s.db, `SELECT o.task_scope_id,e.id,st.stream,st.status_json FROM orchestration_tasks o JOIN orchestration_task_executions te ON te.task_scope_id=o.task_scope_id
		JOIN execution_requests e ON e.id=te.execution_id AND e.state='started' JOIN attempts a ON a.execution_id=e.id AND a.exited_at IS NULL
		JOIN attempt_streams st ON st.attempt_id=a.id WHERE o.project_scope_id=$1`+where+` ORDER BY st.stream`, args, func(rows *sql.Rows) error {
		var scopeID, executionID, stream, body string
		if err := rows.Scan(&scopeID, &executionID, &stream, &body); err != nil {
			return err
		}
		var status loader.Status
		if json.Unmarshal([]byte(body), &status) != nil {
			return nil
		}
		past := map[string]int64{}
		for source, epoch := range data.SourceEpochs(status) {
			if epoch >= 1 {
				past[source] = epoch
			}
		}
		i, ok := index[scopeID]
		if !ok || len(past) == 0 && len(status.Sources) == 0 {
			return nil
		}
		for j := range tasks[i].Executions {
			e := &tasks[i].Executions[j]
			if e.ExecutionID != executionID {
				continue
			}
			if len(past) > 0 {
				if e.StreamEpochs == nil {
					e.StreamEpochs = map[string]map[string]int64{}
				}
				e.StreamEpochs[stream] = past
			}
			if len(status.Sources) > 0 {
				if e.StreamSources == nil {
					e.StreamSources = map[string][]loader.SourceStatus{}
				}
				e.StreamSources[stream] = status.Sources
			}
		}
		return nil
	})
}

type TaskDetail struct {
	TaskStatus
	Spec         json.RawMessage       `json:"spec"`
	Dependencies []TaskRef             `json:"dependencies"`
	Dependents   []TaskRef             `json:"dependents"`
	Executions   []TaskExecutionDetail `json:"executions"`
	Gates        []TaskGate            `json:"gates"`
	Image        string                `json:"image,omitempty"`
}

type TaskRef struct {
	Name  string `json:"name"`
	State string `json:"state"`
}

type TaskGate struct {
	Scope    string `json:"scope"`
	State    string `json:"state"`
	ClosedBy string `json:"closed_by,omitempty"`
	ClosedAt string `json:"closed_at,omitempty"`
}

type TaskExecutionDetail struct {
	TaskExecution
	Attempts       []AttemptDetail `json:"attempts"`
	Gang           []TaskGangRank  `json:"gang,omitempty"`
	Outputs        []TaskOutput    `json:"outputs,omitempty"`
	Waiting        []WaitReason    `json:"waiting,omitempty"`
	FromCheckpoint *CheckpointView `json:"from_checkpoint,omitempty"`
	StreamStarts   []StreamStart   `json:"stream_starts,omitempty"`
}

type StreamStart struct {
	Stream     string            `json:"stream"`
	Task       string            `json:"task"`
	Checkpoint string            `json:"checkpoint"`
	World      int               `json:"world,omitempty"`
	Positions  []loader.Position `json:"positions,omitempty"`
	Problem    string            `json:"problem,omitempty"`
}

func (s *Store) taskStreamStarts(ctx context.Context, taskScopeID string) (map[string][]StreamStart, error) {
	type started struct {
		execution string
		decl      orchestration.StreamDecl
	}
	var found []started
	err := eachRow(ctx, s.db, `SELECT id,streams_json FROM execution_requests WHERE task_scope_id=$1 AND streams_json LIKE '%"start_checkpoint"%' ORDER BY id`, []any{taskScopeID}, func(rows *sql.Rows) error {
		var id, body string
		if err := rows.Scan(&id, &body); err != nil {
			return err
		}
		var decls []orchestration.StreamDecl
		if err := json.Unmarshal([]byte(body), &decls); err != nil {
			return fmt.Errorf("streams of execution %s: %w", id, err)
		}
		for _, d := range decls {
			if d.StartCheckpoint != "" {
				found = append(found, started{id, d})
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := map[string][]StreamStart{}
	for _, f := range found {
		v := StreamStart{Stream: f.decl.Name, Checkpoint: f.decl.StartCheckpoint}
		var payload string
		err := s.db.QueryRowContext(ctx, `SELECT c.payload_json,COALESCE(t.name,'') FROM commands c LEFT JOIN orchestration_task_executions te ON te.execution_id=c.execution_id
			LEFT JOIN orchestration_tasks t ON t.task_scope_id=te.task_scope_id WHERE c.id=$1`, v.Checkpoint).Scan(&payload, &v.Task)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			v.Problem = "Kairo no longer knows the checkpoint"
		case err != nil:
			return nil, err
		default:
			if cp, err := data.StreamStart(f.decl, []byte(payload)); err != nil {
				v.Problem = err.Error()
			} else {
				v.World, v.Positions = cp.World, cp.Positions
			}
		}
		out[f.execution] = append(out[f.execution], v)
	}
	return out, nil
}

type CheckpointView struct {
	CommandID       string          `json:"command_id"`
	Kind            string          `json:"kind"`
	Origin          string          `json:"origin"`
	ContinuationRef string          `json:"continuation_ref,omitempty"`
	Streams         json.RawMessage `json:"streams,omitempty"`
	At              string          `json:"at"`
	DroppedAt       string          `json:"dropped_at,omitempty"`
	DropReason      string          `json:"drop_reason,omitempty"`
	Snapshot        *CheckpointSnap `json:"snapshot,omitempty"`
	InSnapshotOf    *CheckpointSnap `json:"in_snapshot_of,omitempty"`
	SnapshotNote    string          `json:"snapshot_note,omitempty"`
}

type CheckpointSnap struct {
	CommandID string `json:"command_id,omitempty"`
	ObjectID  string `json:"object_id"`
	Name      string `json:"name"`
	State     string `json:"state"`
	Files     *int64 `json:"files,omitempty"`
	Dropped   bool   `json:"dropped,omitempty"`
	Problem   string `json:"problem,omitempty"`
}

const snapshotUnlinked = "no run snapshot is known to be this checkpoint's (it was made before snapshots named their checkpoint, or none is ordered yet)"

type TaskOutput struct {
	ID          string       `json:"id"`
	ExecutionID string       `json:"execution_id"`
	State       string       `json:"state"`
	Lifecycle   string       `json:"lifecycle"`
	Copies      int          `json:"copies"`
	Locations   []OutputCopy `json:"locations,omitempty"`
}

type OutputCopy struct {
	StoreID string `json:"store_id"`
	Path    string `json:"path"`
}

type AttemptDetail struct {
	AttemptView
	StdoutBytes    *int64               `json:"stdout_bytes,omitempty"`
	StderrBytes    *int64               `json:"stderr_bytes,omitempty"`
	NodeID         *string              `json:"node_id,omitempty"`
	ServiceAddress string               `json:"service_address,omitempty"`
	LogProblems    []LogProblem         `json:"log_problems,omitempty"`
	Energy         *AttemptEnergy       `json:"energy,omitempty"`
	RAMPeakBytes   *int64               `json:"ram_peak_bytes,omitempty"`
	RAMHeldPeak    *int64               `json:"ram_held_peak_bytes,omitempty"`
	StoppedBy      string               `json:"stopped_by,omitempty"`
	Checkpoints    []CheckpointView     `json:"checkpoints,omitempty"`
	Streams        []data.AttemptStream `json:"streams,omitempty"`
	Inputs         []AttemptInput       `json:"inputs,omitempty"`
}

type AttemptInput struct {
	data.LaunchInput
	MadeAgainAs string `json:"made_again_as,omitempty"`
}

type TaskGangRank struct {
	Rank        int     `json:"rank"`
	ExecutionID string  `json:"execution_id"`
	State       string  `json:"state"`
	AttemptID   *string `json:"attempt_id,omitempty"`
	ExecutorID  *string `json:"executor_id,omitempty"`
	NodeID      *string `json:"node_id,omitempty"`
	Address     string  `json:"address,omitempty"`
	VNI         *int    `json:"vni,omitempty"`
}

type WaitReason struct {
	ReasonCode string          `json:"reason_code"`
	Scope      string          `json:"scope,omitempty"`
	Detail     json.RawMessage `json:"detail,omitempty"`
	CreatedAt  string          `json:"created_at,omitempty"`
}

func (s *Store) GetTaskDetail(ctx context.Context, project, name string) (TaskDetail, error) {
	task, err := loadTaskTx(ctx, s.db, project, name)
	if err != nil {
		return TaskDetail{}, err
	}
	tasks, err := s.taskStatuses(ctx, task.projectID, TaskFilter{Names: []string{name}})
	if err != nil {
		return TaskDetail{}, err
	}
	if len(tasks) != 1 {
		return TaskDetail{}, ErrNotFound
	}
	detail := TaskDetail{TaskStatus: tasks[0], Spec: json.RawMessage(task.spec), Executions: []TaskExecutionDetail{}, Gates: []TaskGate{}}
	if detail.Image, err = taskImageTx(ctx, s.db, task.scopeID); err != nil {
		return TaskDetail{}, err
	}
	if detail.Dependencies, err = s.taskRefs(ctx, `SELECT t.name,t.state FROM orchestration_task_dependencies d JOIN orchestration_tasks t ON t.task_scope_id=d.dependency_task_scope_id WHERE d.task_scope_id=$1 ORDER BY t.name`, task.scopeID); err != nil {
		return TaskDetail{}, err
	}
	if detail.Dependents, err = s.taskRefs(ctx, `SELECT t.name,t.state FROM orchestration_task_dependencies d JOIN orchestration_tasks t ON t.task_scope_id=d.task_scope_id WHERE d.dependency_task_scope_id=$1 ORDER BY t.name`, task.scopeID); err != nil {
		return TaskDetail{}, err
	}
	err = eachRow(ctx, s.db, `SELECT s.kind,COALESCE(g.state,'open'),`+gateCloserColumns+` FROM coordination_scopes s LEFT JOIN admission_gates g ON g.scope_id=s.id WHERE s.id IN($1,$2,$3) ORDER BY CASE s.kind WHEN 'project' THEN 0 WHEN 'queue' THEN 1 ELSE 2 END`, []any{task.projectID, task.queueScopeID, task.scopeID}, func(rows *sql.Rows) error {
		var gate TaskGate
		var closedBy, closedAt sql.NullString
		if err := rows.Scan(&gate.Scope, &gate.State, &closedBy, &closedAt); err != nil {
			return err
		}
		gate.ClosedBy, gate.ClosedAt = closedBy.String, closedAt.String
		detail.Gates = append(detail.Gates, gate)
		return nil
	})
	if err != nil {
		return TaskDetail{}, err
	}
	attempts, err := s.taskAttemptDetails(ctx, task.scopeID)
	if err != nil {
		return TaskDetail{}, err
	}
	gangs, err := s.taskGangRanks(ctx, task.scopeID)
	if err != nil {
		return TaskDetail{}, err
	}
	blocks, err := s.taskAdmissionBlocks(ctx, task.scopeID)
	if err != nil {
		return TaskDetail{}, err
	}
	logProblems, err := s.taskLogProblems(ctx, task.scopeID)
	if err != nil {
		return TaskDetail{}, err
	}
	energy, err := s.taskAttemptEnergy(ctx, task.scopeID)
	if err != nil {
		return TaskDetail{}, err
	}
	checkpoints, byCommand, startsFrom, err := s.taskCheckpoints(ctx, task.scopeID)
	if err != nil {
		return TaskDetail{}, err
	}
	streams, err := s.TaskAttemptStreams(ctx, task.scopeID)
	if err != nil {
		return TaskDetail{}, err
	}
	for _, list := range attempts {
		for i := range list {
			list[i].LogProblems = logProblems[list[i].ID]
			if e, ok := energy[list[i].ID]; ok {
				list[i].Energy = &e
			}
			list[i].Checkpoints = checkpoints[list[i].ID]
			list[i].Streams = streams[list[i].ID]
		}
	}
	var closed []WaitReason
	for _, gate := range detail.Gates {
		if gate.State == "closed" {
			var who json.RawMessage
			if gate.ClosedBy != "" {
				who, _ = json.Marshal(map[string]string{"closed_by": gate.ClosedBy})
			}
			closed = append(closed, WaitReason{ReasonCode: "scope_gate_closed", Scope: gate.Scope, Detail: who, CreatedAt: gate.ClosedAt})
		}
	}
	outputs, err := s.taskOutputs(ctx, task.scopeID)
	if err != nil {
		return TaskDetail{}, err
	}
	starts, err := s.taskStreamStarts(ctx, task.scopeID)
	if err != nil {
		return TaskDetail{}, err
	}
	for _, execution := range detail.TaskStatus.Executions {
		item := TaskExecutionDetail{TaskExecution: execution, Attempts: attempts[execution.ExecutionID], Gang: gangs[execution.ExecutionID], Outputs: outputs[execution.ExecutionID], StreamStarts: starts[execution.ExecutionID]}
		if item.Attempts == nil {
			item.Attempts = []AttemptDetail{}
		}
		if execution.State == "waiting" || execution.State == "authorized" {
			item.Waiting = append(blocks[execution.ExecutionID], closed...)
		}
		if cp, ok := byCommand[startsFrom[execution.ExecutionID]]; ok {
			item.FromCheckpoint = &cp
		}
		detail.Executions = append(detail.Executions, item)
	}
	return detail, nil
}

func (s *Store) taskCheckpoints(ctx context.Context, taskScopeID string) (map[string][]CheckpointView, map[string]CheckpointView, map[string]string, error) {
	byAttempt, byCommand, startsFrom := map[string][]CheckpointView{}, map[string]CheckpointView{}, map[string]string{}
	err := eachRow(ctx, s.db, `SELECT c.id,c.kind,c.origin,c.attempt_id,c.payload_json,c.updated_at,COALESCE(c.dropped_at,''),COALESCE(c.drop_reason,''),
		COALESCE(d.id,''),COALESCE(d.name,''),COALESCE(d.state,''),
		COALESCE(l.checkpoint_command_id,''),COALESCE(l.id,''),COALESCE(l.name,''),COALESCE(l.state,'')
		FROM commands c JOIN execution_requests e ON e.id=c.execution_id
		LEFT JOIN LATERAL (SELECT d.id,d.name,d.state FROM data_objects d WHERE d.kind='run-snapshot' AND d.checkpoint_command_id=c.id ORDER BY d.created_at,d.id LIMIT 1) d ON TRUE
		LEFT JOIN LATERAL (SELECT l.checkpoint_command_id,l.id,l.name,l.state FROM data_objects l JOIN commands later ON later.id=l.checkpoint_command_id
			WHERE l.kind='run-snapshot' AND later.attempt_id=c.attempt_id AND later.id<>c.id AND later.updated_at::timestamptz>c.updated_at::timestamptz
			AND (l.snapshot_since IS NULL OR l.snapshot_since::timestamptz<c.updated_at::timestamptz)
			ORDER BY l.created_at,l.id LIMIT 1) l ON d.id IS NULL
		WHERE e.task_scope_id=$1 AND c.state='checkpointed' ORDER BY c.updated_at,c.id`, []any{taskScopeID}, func(rows *sql.Rows) error {
		var cp CheckpointView
		var attemptID, payload string
		var snap, later CheckpointSnap
		if err := rows.Scan(&cp.CommandID, &cp.Kind, &cp.Origin, &attemptID, &payload, &cp.At, &cp.DroppedAt, &cp.DropReason, &snap.ObjectID, &snap.Name, &snap.State,
			&later.CommandID, &later.ObjectID, &later.Name, &later.State); err != nil {
			return err
		}
		switch {
		case snap.ObjectID != "":
			cp.Snapshot = &snap
		case later.ObjectID != "":
			cp.InSnapshotOf = &later
			cp.SnapshotNote = "no snapshot of its own: checkpoint " + later.CommandID + " came before the next snapshot, which holds the output as of that checkpoint, so the output as of this one is not kept"
		default:
			cp.SnapshotNote = snapshotUnlinked
		}
		var body struct {
			ContinuationRef string          `json:"continuation_ref"`
			Streams         json.RawMessage `json:"streams"`
		}
		_ = json.Unmarshal([]byte(payload), &body)
		cp.ContinuationRef, cp.Streams = body.ContinuationRef, body.Streams
		byAttempt[attemptID] = append(byAttempt[attemptID], cp)
		byCommand[cp.CommandID] = cp
		return nil
	})
	if err != nil {
		return nil, nil, nil, err
	}
	err = eachRow(ctx, s.db, `SELECT id,input_checkpoint_command_id FROM execution_requests WHERE task_scope_id=$1 AND input_checkpoint_command_id IS NOT NULL`, []any{taskScopeID}, func(rows *sql.Rows) error {
		var id, command string
		if err := rows.Scan(&id, &command); err != nil {
			return err
		}
		startsFrom[id] = command
		return nil
	})
	return byAttempt, byCommand, startsFrom, err
}

func (s *Store) taskOutputs(ctx context.Context, taskScopeID string) (map[string][]TaskOutput, error) {
	out := map[string][]TaskOutput{}
	err := eachRow(ctx, s.db, `SELECT o.execution_id,e.id,d.id,d.state,d.lifecycle,
		COALESCE((SELECT json_agg(json_build_object('store_id',c.store_id,'path',c.path) ORDER BY c.store_id)
			FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL),'[]')
		FROM orchestration_task_executions o
		LEFT JOIN execution_gangs g ON g.leader_execution_id=o.execution_id
		LEFT JOIN gang_members gm ON gm.gang_id=g.id
		JOIN execution_requests e ON e.id=COALESCE(gm.execution_id,o.execution_id)`+data.TaskRunStartJoin+`
		JOIN data_objects d ON d.kind='output' AND d.source_id=`+data.ExecutionRunID+`
		WHERE o.task_scope_id=$1 ORDER BY o.execution_id,COALESCE(gm.rank,0),d.created_at,d.id`, []any{taskScopeID}, func(rows *sql.Rows) error {
		var executionID string
		var output TaskOutput
		var locations []byte
		if err := rows.Scan(&executionID, &output.ExecutionID, &output.ID, &output.State, &output.Lifecycle, &locations); err != nil {
			return err
		}
		if err := json.Unmarshal(locations, &output.Locations); err != nil {
			return err
		}
		output.Copies = len(output.Locations)
		out[executionID] = append(out[executionID], output)
		return nil
	})
	return out, err
}

func (s *Store) taskRefs(ctx context.Context, query, taskScopeID string) ([]TaskRef, error) {
	out := []TaskRef{}
	err := eachRow(ctx, s.db, query, []any{taskScopeID}, func(rows *sql.Rows) error {
		var ref TaskRef
		if err := rows.Scan(&ref.Name, &ref.State); err != nil {
			return err
		}
		out = append(out, ref)
		return nil
	})
	return out, err
}

func (s *Store) taskAttemptDetails(ctx context.Context, taskScopeID string) (map[string][]AttemptDetail, error) {
	out := map[string][]AttemptDetail{}
	objects := map[string]bool{}
	err := eachRow(ctx, s.db, `SELECT x.node_id,COALESCE(u.ram_peak_bytes,u.ram_bytes),u.ram_held_peak_bytes,COALESCE(sa.address,''),COALESCE(a.inputs_json,''),COALESCE((SELECT 'Kairo, '||y.reason FROM yield_terminations y WHERE y.attempt_id=a.id),
			(SELECT 'Kairo, for its gang: '||g.reason FROM gang_terminations g WHERE g.attempt_id=a.id),(SELECT 'Kairo, quarantining its node' FROM quarantine_terminations q WHERE q.attempt_id=a.id),''),`+attemptColumns+` FROM orchestration_task_executions te JOIN attempts a ON a.execution_id=te.execution_id LEFT JOIN executors x ON x.id=a.executor_id
		LEFT JOIN attempt_usage u ON u.attempt_id=a.id LEFT JOIN fabric_service_addresses sa ON sa.kind='attempt' AND sa.owner=a.id
		WHERE te.task_scope_id=$1 ORDER BY COALESCE(a.authorized_at,a.started_at) NULLS FIRST,a.id`, []any{taskScopeID}, func(rows *sql.Rows) error {
		var nodeID *string
		var ram, held *int64
		var address, inputs, stopped string
		v, err := scanAttempt(rows, &nodeID, &ram, &held, &address, &inputs, &stopped)
		if err != nil {
			return err
		}
		detail := AttemptDetail{AttemptView: v, NodeID: nodeID, RAMPeakBytes: ram, RAMHeldPeak: held, ServiceAddress: address, StoppedBy: stopped}
		if inputs != "" {
			var read []data.LaunchInput
			if err := json.Unmarshal([]byte(inputs), &read); err == nil {
				for _, in := range read {
					detail.Inputs = append(detail.Inputs, AttemptInput{LaunchInput: in})
					if in.Object != "" {
						objects[in.Object] = true
					}
				}
			}
		}
		out[v.ExecutionID] = append(out[v.ExecutionID], detail)
		return nil
	})
	if err != nil || len(objects) == 0 {
		return out, err
	}
	ids := make([]string, 0, len(objects))
	for id := range objects {
		ids = append(ids, id)
	}
	again := map[string]string{}
	if err = eachRow(ctx, s.db, `SELECT id,regenerated_as FROM data_objects WHERE id=ANY($1::text[]) AND regenerated_as IS NOT NULL`, []any{ids}, func(rows *sql.Rows) error {
		var id, as string
		if err := rows.Scan(&id, &as); err != nil {
			return err
		}
		again[id] = as
		return nil
	}); err != nil {
		return out, err
	}
	for _, details := range out {
		for i := range details {
			for j := range details[i].Inputs {
				details[i].Inputs[j].MadeAgainAs = again[details[i].Inputs[j].Object]
			}
		}
	}
	return out, nil
}

func (s *Store) taskGangRanks(ctx context.Context, taskScopeID string) (map[string][]TaskGangRank, error) {
	out := map[string][]TaskGangRank{}
	err := eachRow(ctx, s.db, `SELECT g.leader_execution_id,m.rank,m.execution_id,e.state,a.id,COALESCE(a.executor_id,l.executor_id),x.node_id,
		COALESCE(p.address,''),p.vni
		FROM orchestration_task_executions te JOIN execution_gangs g ON g.leader_execution_id=te.execution_id JOIN gang_members m ON m.gang_id=g.id JOIN execution_requests e ON e.id=m.execution_id LEFT JOIN attempts a ON a.execution_id=e.id`+latestLeaseJoin+`
		LEFT JOIN executors x ON x.id=COALESCE(a.executor_id,l.executor_id)
		LEFT JOIN LATERAL (SELECT gpl.address,gp.vni FROM gang_placement_leases gpl JOIN gang_placements gp ON gp.id=gpl.placement_id
			WHERE gpl.execution_id=e.id ORDER BY gp.created_at DESC LIMIT 1) p ON true
		WHERE te.task_scope_id=$1 ORDER BY m.rank`, []any{taskScopeID}, func(rows *sql.Rows) error {
		var leaderID string
		var r TaskGangRank
		if err := rows.Scan(&leaderID, &r.Rank, &r.ExecutionID, &r.State, &r.AttemptID, &r.ExecutorID, &r.NodeID, &r.Address, &r.VNI); err != nil {
			return err
		}
		out[leaderID] = append(out[leaderID], r)
		return nil
	})
	return out, err
}

func (s *Store) taskAdmissionBlocks(ctx context.Context, taskScopeID string) (map[string][]WaitReason, error) {
	out := map[string][]WaitReason{}
	err := eachRow(ctx, s.db, `SELECT b.execution_id,b.reason_code,b.detail_json,b.created_at FROM orchestration_task_executions te JOIN execution_requests e ON e.id=te.execution_id JOIN admission_blocks b ON b.execution_id=e.id
		WHERE te.task_scope_id=$1 AND e.state IN('waiting','authorized') AND b.cleared_at IS NULL
		UNION ALL
		SELECT w.execution_id,w.reason_code,w.detail_json,w.since FROM orchestration_task_executions te JOIN execution_requests e ON e.id=te.execution_id JOIN admission_waits w ON w.execution_id=e.id
		WHERE te.task_scope_id=$2 AND e.state='waiting'
		ORDER BY 4`, []any{taskScopeID, taskScopeID}, func(rows *sql.Rows) error {
		var executionID, detail string
		var w WaitReason
		if err := rows.Scan(&executionID, &w.ReasonCode, &detail, &w.CreatedAt); err != nil {
			return err
		}
		if json.Valid([]byte(detail)) {
			w.Detail = json.RawMessage(detail)
		}
		out[executionID] = append(out[executionID], w)
		return nil
	})
	return out, err
}
