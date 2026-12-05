package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

type snapshotPart struct {
	ObjectID      string
	SourceID      string
	StoreID       string
	State         string
	Files         sql.NullInt64
	DroppedAt     sql.NullString
	PackProblem   sql.NullString
	PackBytes     int64
	ContentBytes  int64
	PresentListed bool
}

const snapshotPartColumns = `id,source_id,store_id,state,files,dropped_at,pack_problem,COALESCE(pack_bytes,0),COALESCE(content_bytes,0),present_listed`

func scanSnapshotPart(row interface{ Scan(...any) error }) (snapshotPart, error) {
	var p snapshotPart
	err := row.Scan(&p.ObjectID, &p.SourceID, &p.StoreID, &p.State, &p.Files, &p.DroppedAt, &p.PackProblem, &p.PackBytes, &p.ContentBytes, &p.PresentListed)
	return p, err
}

func (p snapshotPart) label() string {
	seq, _ := snapshotSeq(p.SourceID)
	return fmt.Sprintf("snapshot ~%d (%s)", seq, p.ObjectID)
}

func (p snapshotPart) empty() bool { return p.Files.Valid && p.Files.Int64 == 0 }

func dropReasonTx(ctx context.Context, q dbtx.Queryer, objectID string) (string, error) {
	var reason sql.NullString
	err := q.QueryRowContext(ctx, `SELECT payload_json::jsonb->>'reason' FROM coordination_events WHERE event_type='data_dropped' AND aggregate_id=$1 ORDER BY sequence DESC LIMIT 1`, objectID).Scan(&reason)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !reason.Valid {
		return "no reason recorded", nil
	}
	return reason.String, err
}

func earlierSnapshotsTx(ctx context.Context, q dbtx.Queryer, head snapshotPart) ([]snapshotPart, error) {
	seq, ok := snapshotSeq(head.SourceID)
	if !ok {
		return nil, nil
	}
	var out []snapshotPart
	err := dbtx.EachRow(ctx, q, `SELECT `+snapshotPartColumns+` FROM data_objects WHERE kind='run-snapshot' AND store_id=$1 AND source_id ~ '~[0-9]+$'
		AND split_part(source_id,'~',1)=$2 AND (CASE WHEN source_id ~ '~[0-9]+$' THEN split_part(source_id,'~',2)::bigint END)<$3
		ORDER BY (CASE WHEN source_id ~ '~[0-9]+$' THEN split_part(source_id,'~',2)::bigint END),created_at,id`, []any{head.StoreID, RunOfSnapshot(head.SourceID), seq}, func(rows *sql.Rows) error {
		p, err := scanSnapshotPart(rows)
		if err != nil {
			return err
		}
		out = append(out, p)
		return nil
	})
	return out, err
}

func snapshotChainTx(ctx context.Context, q dbtx.Queryer, headID string) ([]snapshotPart, bool, error) {
	var kind string
	err := q.QueryRowContext(ctx, `SELECT kind FROM data_objects WHERE id=$1`, headID).Scan(&kind)
	if errors.Is(err, sql.ErrNoRows) || err == nil && kind != ObjectRunSnapshot {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	head, err := scanSnapshotPart(q.QueryRowContext(ctx, `SELECT `+snapshotPartColumns+` FROM data_objects WHERE id=$1`, headID))
	if err != nil || !head.PresentListed {
		return nil, false, err
	}
	earlier, err := earlierSnapshotsTx(ctx, q, head)
	if err != nil {
		return nil, false, err
	}
	var chain []snapshotPart
	for _, p := range earlier {
		if !p.empty() && !p.DroppedAt.Valid && p.State == "packed" {
			chain = append(chain, p)
		}
	}
	return chain, true, nil
}

type CheckpointInput struct {
	CommandID string
	Head      string
	Problem   string
	Wait      string
}

func checkpointCommandTx(ctx context.Context, q dbtx.Queryer, projectScopeID, task, checkpoint string) (string, string, error) {
	var taskScopeID string
	err := q.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name=$2`, projectScopeID, task).Scan(&taskScopeID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "the project has no task " + task, nil
	}
	if err != nil {
		return "", "", err
	}
	if checkpoint == datainput.LatestCheckpoint {
		var id string
		err := q.QueryRowContext(ctx, `SELECT c.id FROM commands c JOIN orchestration_task_executions te ON te.execution_id=c.execution_id
			WHERE te.task_scope_id=$1 AND c.state='checkpointed' AND EXISTS(SELECT 1 FROM data_objects d WHERE d.kind='run-snapshot' AND d.checkpoint_command_id=c.id AND d.dropped_at IS NULL)
			ORDER BY c.updated_at::timestamptz DESC,c.id DESC LIMIT 1`, taskScopeID).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return "", "task " + task + " has no checkpoint with a snapshot yet (kairo task checkpoint " + task + " --wait makes one)", nil
		}
		return id, "", err
	}
	var state string
	var scope sql.NullString
	err = q.QueryRowContext(ctx, `SELECT c.state,te.task_scope_id FROM commands c LEFT JOIN orchestration_task_executions te ON te.execution_id=c.execution_id WHERE c.id=$1`, checkpoint).Scan(&state, &scope)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (scope.String != taskScopeID || state != "checkpointed") {
		return "", checkpoint + " is not a checkpoint of task " + task, nil
	}
	return checkpoint, "", err
}

func CheckpointInputTx(ctx context.Context, q dbtx.Queryer, projectScopeID string, in datainput.Input) (CheckpointInput, error) {
	commandID, problem, err := checkpointCommandTx(ctx, q, projectScopeID, in.Task, in.Checkpoint)
	if err != nil || problem != "" {
		return CheckpointInput{Problem: problem}, err
	}
	out := CheckpointInput{CommandID: commandID}
	what := "checkpoint " + commandID + " of task " + in.Task
	head, err := scanSnapshotPart(q.QueryRowContext(ctx, `SELECT `+snapshotPartColumns+` FROM data_objects WHERE kind='run-snapshot' AND checkpoint_command_id=$1 ORDER BY created_at,id LIMIT 1`, commandID))
	if errors.Is(err, sql.ErrNoRows) {
		var later, laterObject string
		err = q.QueryRowContext(ctx, `SELECT l.checkpoint_command_id,l.id FROM commands c JOIN commands later ON later.attempt_id=c.attempt_id AND later.id<>c.id AND later.updated_at::timestamptz>c.updated_at::timestamptz
			JOIN data_objects l ON l.kind='run-snapshot' AND l.checkpoint_command_id=later.id AND (l.snapshot_since IS NULL OR l.snapshot_since::timestamptz<c.updated_at::timestamptz)
			WHERE c.id=$1 ORDER BY l.created_at,l.id LIMIT 1`, commandID).Scan(&later, &laterObject)
		if errors.Is(err, sql.ErrNoRows) {
			out.Wait = what + " has no snapshot yet"
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out.Problem = fmt.Sprintf("%s has no snapshot of its own: a later checkpoint's snapshot (%s) was taken before its own, so its state is that of checkpoint %s (read checkpoint = %q)", what, laterObject, later, later)
		return out, nil
	}
	if err != nil {
		return out, err
	}
	out.Head = head.ObjectID
	if head.DroppedAt.Valid {
		reason, err := dropReasonTx(ctx, q, head.ObjectID)
		if err != nil {
			return out, err
		}
		out.Problem = fmt.Sprintf("the snapshot of %s (%s) was dropped at %s: %s", what, head.ObjectID, head.DroppedAt.String, reason)
		return out, nil
	}
	switch {
	case head.State == "packing" && head.PackProblem.Valid:
		out.Wait = fmt.Sprintf("the snapshot of %s (%s) is not packed yet: %s", what, head.ObjectID, head.PackProblem.String)
		return out, nil
	case head.State == "packing":
		out.Wait = fmt.Sprintf("the snapshot of %s (%s) is being packed", what, head.ObjectID)
		return out, nil
	case head.State != "packed":
		out.Problem = fmt.Sprintf("the snapshot of %s (%s) is %s", what, head.ObjectID, head.State)
		return out, nil
	case !head.PresentListed:
		out.Problem = fmt.Sprintf("the snapshot of %s (%s) does not list every file its run's output held then (it was packed before snapshots did), so that output cannot be put together from it: read a later checkpoint", what, head.ObjectID)
		return out, nil
	}
	earlier, err := earlierSnapshotsTx(ctx, q, head)
	if err != nil {
		return out, err
	}
	for _, p := range earlier {
		if p.empty() {
			continue
		}
		if p.DroppedAt.Valid {
			reason, err := dropReasonTx(ctx, q, p.ObjectID)
			if err != nil {
				return out, err
			}
			out.Problem = fmt.Sprintf("the output at %s cannot be put together: %s of its run was dropped at %s (%s)", what, p.label(), p.DroppedAt.String, reason)
			return out, nil
		}
		switch {
		case p.State == "packing":
			if out.Wait == "" {
				out.Wait = fmt.Sprintf("%s of its run, needed to put together the output at %s, is being packed", p.label(), what)
			}
		case p.State != "packed":
			out.Problem = fmt.Sprintf("the output at %s cannot be put together: %s of its run is %s", what, p.label(), p.State)
			return out, nil
		}
	}
	return out, nil
}

func FixCheckpointInputsTx(ctx context.Context, q dbtx.Queryer, projectScopeID string, inputs []datainput.Input) ([]datainput.Input, error) {
	var out []datainput.Input
	for i, in := range inputs {
		if in.Checkpoint != datainput.LatestCheckpoint {
			continue
		}
		commandID, problem, err := checkpointCommandTx(ctx, q, projectScopeID, in.Task, in.Checkpoint)
		if err != nil {
			return nil, err
		}
		if problem != "" {
			continue
		}
		if out == nil {
			out = append([]datainput.Input(nil), inputs...)
		}
		out[i].Checkpoint = commandID
	}
	if out == nil {
		return inputs, nil
	}
	return out, nil
}

func checkpointRefsTx(ctx context.Context, q dbtx.Queryer, objectID string) ([]map[string]string, error) {
	part, err := scanSnapshotPart(q.QueryRowContext(ctx, `SELECT `+snapshotPartColumns+` FROM data_objects WHERE id=$1`, objectID))
	if err != nil {
		return nil, err
	}
	seq, ok := snapshotSeq(part.SourceID)
	if !ok {
		return nil, nil
	}
	var refs []map[string]string
	heads := map[string]bool{}
	err = dbtx.EachRow(ctx, q, `SELECT checkpoint_command_id FROM data_objects WHERE kind='run-snapshot' AND store_id=$1 AND checkpoint_command_id IS NOT NULL AND source_id ~ '~[0-9]+$'
		AND split_part(source_id,'~',1)=$2 AND (CASE WHEN source_id ~ '~[0-9]+$' THEN split_part(source_id,'~',2)::bigint END)>=$3`, []any{part.StoreID, RunOfSnapshot(part.SourceID), seq}, func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		heads[id] = true
		refs = append(refs, map[string]string{"checkpoint": id})
		return nil
	})
	if err != nil || len(heads) == 0 {
		return refs, err
	}
	var task, projectScopeID string
	err = q.QueryRowContext(ctx, `SELECT t.name,t.project_scope_id FROM orchestration_task_executions o JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id
		WHERE o.execution_id=regexp_replace($1,'-rank[0-9]+$','')`, RunOfSnapshot(part.SourceID)).Scan(&task, &projectScopeID)
	if errors.Is(err, sql.ErrNoRows) {
		return refs, nil
	}
	if err != nil {
		return nil, err
	}
	latest, problem, err := checkpointCommandTx(ctx, q, projectScopeID, task, datainput.LatestCheckpoint)
	if err != nil {
		return nil, err
	}
	if problem == "" && heads[latest] {
		refs = append(refs, map[string]string{"task": task, "checkpoint": datainput.LatestCheckpoint})
	}
	return refs, nil
}

func listedSnapshotTx(ctx context.Context, q dbtx.Queryer, objectID string) (bool, error) {
	var listed bool
	err := q.QueryRowContext(ctx, `SELECT kind='run-snapshot' AND present_listed FROM data_objects WHERE id=$1`, objectID).Scan(&listed)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return listed, err
}

func chainsRefusedTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, objectID, node string) (string, error) {
	listed, err := listedSnapshotTx(ctx, q, objectID)
	if err != nil || !listed {
		return "", err
	}
	stores, err := placementStoresTx(ctx, q, declared, node)
	if err != nil {
		return "", err
	}
	for _, s := range stores {
		info, err := ExecutorInfoTx(ctx, q, s.executor)
		if err != nil {
			return "", err
		}
		if info.chains {
			return "", nil
		}
	}
	return "the agent on " + node + " cannot bring a checkpoint's snapshots yet", nil
}
