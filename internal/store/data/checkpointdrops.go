package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const (
	RemovalRemoving = "removing"
	RemovalRemoved  = "removed"
	RemovalKept     = "kept"
)

const containerOutputDir = "/kairo/output"

type CheckpointRemoval struct {
	CommandID string `json:"command_id"`
	RunID     string `json:"run_id"`
	StoreID   string `json:"store_id"`
	Root      string `json:"root"`
	File      string `json:"file"`
	Claimed   bool   `json:"claimed,omitempty"`
}

type CheckpointRemovalSettled struct {
	CommandID  string `json:"command_id"`
	RunID      string `json:"run_id"`
	StoreID    string `json:"store_id"`
	ExecutorID string `json:"executor_id"`
	State      string `json:"state"`
	Bytes      int64  `json:"bytes,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

var ErrRemovalRefused = errors.New("checkpoint not removed")

type taskKeep struct {
	scopeID, projectID, name string
	keep                     int
}

type publishedCheckpoint struct {
	commandID, ref, executionID, nodeID string
	dropped                             bool
	file                                string
	inRun                               bool
}

func (s *Store) DropCheckpoints(ctx context.Context) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var tasks []taskKeep
	err = dbtx.EachRow(ctx, tx, `SELECT t.task_scope_id,t.project_scope_id,t.name,k.keep FROM orchestration_tasks t
		CROSS JOIN LATERAL (SELECT COALESCE((t.execution_template_json::jsonb->>'checkpoint_keep_last')::int,0) AS keep) k
		WHERE k.keep>0 AND (SELECT COUNT(*) FROM commands c JOIN orchestration_task_executions te ON te.execution_id=c.execution_id
			WHERE te.task_scope_id=t.task_scope_id AND c.state='checkpointed' AND c.dropped_at IS NULL
			AND COALESCE(c.payload_json::jsonb->>'continuation_ref','')<>'')>k.keep
		ORDER BY t.task_scope_id`, nil, func(rows *sql.Rows) error {
		var t taskKeep
		if err := rows.Scan(&t.scopeID, &t.projectID, &t.name, &t.keep); err != nil {
			return err
		}
		tasks = append(tasks, t)
		return nil
	})
	if err != nil {
		return err
	}
	for _, t := range tasks {
		if err := dropTaskCheckpointsTx(ctx, tx, t); err != nil {
			return fmt.Errorf("task %s: %w", t.name, err)
		}
	}
	if err := dropCheckpointImportsTx(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

func dropTaskCheckpointsTx(ctx context.Context, tx *sql.Tx, t taskKeep) error {
	var all []publishedCheckpoint
	err := dbtx.EachRow(ctx, tx, `SELECT c.id,c.payload_json::jsonb->>'continuation_ref',c.execution_id,x.node_id,c.dropped_at IS NOT NULL
		FROM commands c JOIN orchestration_task_executions te ON te.execution_id=c.execution_id
		JOIN attempts a ON a.id=c.attempt_id JOIN executors x ON x.id=a.executor_id
		WHERE te.task_scope_id=$1 AND c.state='checkpointed' AND COALESCE(c.payload_json::jsonb->>'continuation_ref','')<>''
		ORDER BY c.updated_at::timestamptz DESC,c.id DESC FOR UPDATE OF c`, []any{t.scopeID}, func(rows *sql.Rows) error {
		var p publishedCheckpoint
		if err := rows.Scan(&p.commandID, &p.ref, &p.executionID, &p.nodeID, &p.dropped); err != nil {
			return err
		}
		all = append(all, p)
		return nil
	})
	if err != nil {
		return err
	}
	pinnedCommands, pinnedRefs := map[string]bool{}, map[string]bool{}
	err = dbtx.EachRow(ctx, tx, `SELECT COALESCE(input_checkpoint_command_id,''),COALESCE(input_continuation_ref,'') FROM execution_requests WHERE task_scope_id=$1 AND state<>'terminal'
		UNION ALL SELECT COALESCE(execution_spec_json::jsonb->>'input_checkpoint_command',''),COALESCE(execution_spec_json::jsonb->>'input_continuation_ref','')
		FROM orchestration_decisions WHERE task_scope_id=$1 AND state='planned'`, []any{t.scopeID}, func(rows *sql.Rows) error {
		var command, ref string
		if err := rows.Scan(&command, &ref); err != nil {
			return err
		}
		pinnedCommands[command], pinnedRefs[ref] = command != "", ref != ""
		return nil
	})
	if err != nil {
		return err
	}
	runDirs := map[string][]string{}
	for i := range all {
		p := &all[i]
		dirs, ok := runDirs[p.executionID]
		if !ok {
			runID, err := RunIDTx(ctx, tx, p.executionID)
			if err != nil {
				return err
			}
			err = dbtx.EachRow(ctx, tx, `SELECT path FROM run_outputs WHERE run_id=$1`, []any{runID}, func(rows *sql.Rows) error {
				var dir string
				if err := rows.Scan(&dir); err != nil {
					return err
				}
				dirs = append(dirs, dir)
				return nil
			})
			if err != nil {
				return err
			}
			runDirs[p.executionID] = dirs
		}
		p.file, p.inRun = CheckpointFile(p.ref, dirs)
	}
	var keptFiles []string
	var candidates []publishedCheckpoint
	for i, p := range all {
		if i < t.keep || pinnedCommands[p.commandID] || pinnedRefs[p.ref] {
			if p.inRun {
				keptFiles = append(keptFiles, p.file)
			}
			continue
		}
		if !p.dropped {
			candidates = append(candidates, p)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	type target struct{ runID, storeID, executorID string }
	var targets []target
	err = dbtx.EachRow(ctx, tx, `SELECT o.run_id,o.store_id,o.executor_id FROM run_outputs o WHERE o.state='active'
		AND o.run_id IN (SELECT `+ExecutionRunID+` FROM execution_requests e`+ExecutionRunJoins+` WHERE e.task_scope_id=$1)
		AND NOT EXISTS(SELECT 1 FROM data_objects d WHERE d.kind='output' AND d.source_id=o.run_id AND d.store_id=o.store_id)
		ORDER BY o.run_id,o.store_id`, []any{t.scopeID}, func(rows *sql.Rows) error {
		var x target
		if err := rows.Scan(&x.runID, &x.storeID, &x.executorID); err != nil {
			return err
		}
		targets = append(targets, x)
		return nil
	})
	if err != nil {
		return err
	}
	live := targets[:0]
	for _, x := range targets {
		ended, err := RunEndedTx(ctx, tx, x.runID)
		if err != nil {
			return err
		}
		if !ended {
			live = append(live, x)
		}
	}
	stamp := dbtx.Now()
	reason := fmt.Sprintf("checkpoint_keep_last = %d: the newer checkpoints are kept", t.keep)
	for _, p := range candidates {
		why := reason
		var removing []string
		switch {
		case !p.inRun:
			why += "; its file is outside the run's output directory: left where it is"
		case sharesFile(p.file, keptFiles):
			why += "; its file is also a kept checkpoint's: left in place"
		default:
			for _, x := range live {
				if err := checkMade(recRemoval, RemovalRemoving); err != nil {
					return err
				}
				result, err := tx.ExecContext(ctx, `INSERT INTO checkpoint_removals(command_id,run_id,store_id,executor_id,path,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$7)
					ON CONFLICT DO NOTHING`, p.commandID, x.runID, x.storeID, x.executorID, p.file, RemovalRemoving, stamp)
				if err != nil {
					return err
				}
				if n, _ := result.RowsAffected(); n > 0 {
					removing = append(removing, x.runID)
				}
			}
			if len(removing) == 0 {
				why += "; no running run's output directory holds it: left in the runs' outputs"
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE commands SET dropped_at=$1,drop_reason=$2 WHERE id=$3 AND dropped_at IS NULL`, stamp, why, p.commandID); err != nil {
			return err
		}
		if err := dbtx.AppendEvent(ctx, tx, "checkpoint_dropped", &t.projectID, "command", p.commandID, nil, map[string]any{
			"actor": "kairo", "task": t.name, "execution_id": p.executionID, "continuation_ref": p.ref, "keep_last": t.keep, "reason": why, "removed_from_runs": removing}); err != nil {
			return err
		}
	}
	return nil
}

func dropCheckpointImportsTx(ctx context.Context, tx *sql.Tx) error {
	type found struct {
		commandID, objectID string
		projectID           sql.NullString
		packBytes           int64
	}
	var imports []found
	err := dbtx.EachRow(ctx, tx, `SELECT DISTINCT ON (d.id) c.id,d.id,d.project_scope_id,COALESCE(d.pack_bytes,0) FROM commands c
		JOIN attempts a ON a.id=c.attempt_id JOIN executors x ON x.id=a.executor_id
		JOIN executors dx ON dx.node_id=x.node_id
		JOIN data_objects d ON d.executor_id=dx.id AND d.kind='import' AND d.source_path=c.payload_json::jsonb->>'continuation_ref'
		WHERE c.dropped_at IS NOT NULL AND c.state='checkpointed' AND d.dropped_at IS NULL AND d.state='packed' AND d.lifecycle='durable'
		AND starts_with(COALESCE(d.name,''),'checkpoints/')
		AND NOT EXISTS(SELECT 1 FROM commands k WHERE k.state='checkpointed' AND k.dropped_at IS NULL AND k.payload_json::jsonb->>'continuation_ref'=d.source_path)
		ORDER BY d.id`, nil, func(rows *sql.Rows) error {
		var f found
		if err := rows.Scan(&f.commandID, &f.objectID, &f.projectID, &f.packBytes); err != nil {
			return err
		}
		imports = append(imports, f)
		return nil
	})
	if err != nil {
		return err
	}
	stamp := dbtx.Now()
	for _, f := range imports {
		why, err := PinnedSourceTx(ctx, tx, f.objectID)
		if err != nil {
			return err
		}
		var fetching, verified int
		if err := tx.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM object_placements WHERE object_id=$1 AND state='fetching'),
			(SELECT COUNT(*) FROM object_copies WHERE object_id=$1 AND state='verified' AND check_problem IS NULL)`, f.objectID).Scan(&fetching, &verified); err != nil {
			return err
		}
		if why != "" || fetching > 0 || verified == 0 {
			continue
		}
		if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET lifecycle='temporal',dropped_at=$1,updated_at=$1 WHERE id=$2 AND dropped_at IS NULL`, stamp, f.objectID); err != nil {
			return err
		}
		var project *string
		if f.projectID.Valid {
			project = &f.projectID.String
		}
		if err := dbtx.AppendEvent(ctx, tx, "data_dropped", project, "object", f.objectID, nil, map[string]any{
			"actor": "kairo", "reason": "the checkpoint it keeps was dropped (" + f.commandID + ")", "pack_bytes": f.packBytes}); err != nil {
			return err
		}
	}
	return nil
}

func CheckpointFile(ref string, runDirs []string) (string, bool) {
	if strings.HasPrefix(ref, containerOutputDir+"/") {
		return cleanRunFile(strings.Split(strings.TrimPrefix(ref, containerOutputDir+"/"), "/"))
	}
	for _, dir := range runDirs {
		if dir == "" || !machine.PathUnder(ref, dir) {
			continue
		}
		names, under := pathNames(ref), pathNames(dir)
		if len(names) <= len(under) {
			return "", false
		}
		return cleanRunFile(names[len(under):])
	}
	return "", false
}

func pathNames(p string) []string {
	var out []string
	for _, name := range strings.Split(strings.ReplaceAll(p, `\`, "/"), "/") {
		if name != "" && name != "." {
			out = append(out, name)
		}
	}
	return out
}

func cleanRunFile(names []string) (string, bool) {
	var kept []string
	for _, name := range names {
		switch name {
		case "", ".":
			continue
		case "..":
			return "", false
		}
		kept = append(kept, name)
	}
	if len(kept) == 0 {
		return "", false
	}
	file := path.Join(kept...)
	return file, file != "" && file != "." && !strings.HasPrefix(file, "../")
}

func sharesFile(file string, kept []string) bool {
	for _, k := range kept {
		if k == file || strings.HasPrefix(k, file+"/") || strings.HasPrefix(file, k+"/") {
			return true
		}
	}
	return false
}

func (s *Store) CheckpointRemovalsToMake(ctx context.Context, executorID string) ([]CheckpointRemoval, error) {
	tx, err := s.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	roots := map[string]string{}
	for _, d := range declared {
		if d.Class == machine.StoreVolatile {
			roots[d.ID] = d.Root
		}
	}
	out := []CheckpointRemoval{}
	err = dbtx.EachRow(ctx, tx, `SELECT r.command_id,r.run_id,r.store_id,r.path,r.claimed_at IS NOT NULL,o.root FROM checkpoint_removals r
		JOIN run_outputs o ON o.run_id=r.run_id AND o.store_id=r.store_id AND o.executor_id=r.executor_id
		WHERE r.executor_id=$1 AND r.state='removing' ORDER BY r.created_at,r.command_id,r.run_id`, []any{executorID}, func(rows *sql.Rows) error {
		var r CheckpointRemoval
		if err := rows.Scan(&r.CommandID, &r.RunID, &r.StoreID, &r.File, &r.Claimed, &r.Root); err != nil {
			return err
		}
		if root, ok := roots[r.StoreID]; ok && root == r.Root {
			out = append(out, r)
		}
		return nil
	})
	return out, err
}

func (s *Store) SettleCheckpointRemoval(ctx context.Context, settled CheckpointRemovalSettled) error {
	switch settled.State {
	case RemovalRemoving, RemovalRemoved, RemovalKept:
	default:
		return fmt.Errorf("%w: a checkpoint's file is claimed removing, removed or kept, not %q", ErrRemovalRefused, settled.State)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var executorID, state, file, nodeID string
	var claimed bool
	var projectID sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT r.executor_id,r.state,r.path,r.claimed_at IS NOT NULL,x.node_id,e.project_scope_id FROM checkpoint_removals r
		JOIN executors x ON x.id=r.executor_id JOIN commands c ON c.id=r.command_id JOIN execution_requests e ON e.id=c.execution_id
		WHERE r.command_id=$1 AND r.run_id=$2 AND r.store_id=$3 FOR UPDATE OF r`, settled.CommandID, settled.RunID, settled.StoreID).
		Scan(&executorID, &state, &file, &claimed, &nodeID, &projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return dbtx.ErrNotFound
	}
	if err != nil {
		return err
	}
	if executorID != settled.ExecutorID {
		return fmt.Errorf("%w: the removal of %s from run %s is executor %s's, not %s's", ErrRemovalRefused, file, settled.RunID, executorID, settled.ExecutorID)
	}
	if state == settled.State && (state != RemovalRemoving || claimed) {
		return tx.Commit()
	}
	if state != RemovalRemoving {
		return fmt.Errorf("%w: the removal of %s from run %s is %s", ErrRemovalRefused, file, settled.RunID, state)
	}
	t := dbtx.Now()
	var project *string
	if projectID.Valid {
		project = &projectID.String
	}
	switch settled.State {
	case RemovalRemoving:
		ended, err := RunEndedTx(ctx, tx, settled.RunID)
		if err != nil {
			return err
		}
		var packed bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM data_objects WHERE kind='output' AND source_id=$1 AND store_id=$2)`, settled.RunID, settled.StoreID).Scan(&packed); err != nil {
			return err
		}
		if ended || packed {
			why := "the run ended before it was removed: it is in the run's output"
			if err := keepRemovalTx(ctx, tx, settled, why, project, t); err != nil {
				return err
			}
			if err := tx.Commit(); err != nil {
				return err
			}
			return fmt.Errorf("%w: %s", ErrRemovalRefused, why)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE checkpoint_removals SET claimed_at=$1,updated_at=$1 WHERE command_id=$2 AND run_id=$3 AND store_id=$4`, t, settled.CommandID, settled.RunID, settled.StoreID); err != nil {
			return err
		}
		return tx.Commit()
	case RemovalRemoved:
		if !claimed {
			return fmt.Errorf("%w: %s is removed from run %s only once claimed", ErrRemovalRefused, file, settled.RunID)
		}
		if err := checkTransition(recRemoval, state, RemovalRemoved); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE checkpoint_removals SET state='removed',bytes=$1,problem=NULL,updated_at=$2 WHERE command_id=$3 AND run_id=$4 AND store_id=$5`,
			settled.Bytes, t, settled.CommandID, settled.RunID, settled.StoreID); err != nil {
			return err
		}
		if settled.Bytes > 0 {
			if _, err := tx.ExecContext(ctx, `INSERT INTO node_trims(node_id,requested_at,requested_bytes,updated_at) VALUES($1,$2,$3,$4)
				ON CONFLICT(node_id) DO UPDATE SET requested_at=excluded.requested_at,requested_bytes=node_trims.requested_bytes+excluded.requested_bytes,updated_at=excluded.updated_at`,
				nodeID, t, settled.Bytes, t); err != nil {
				return err
			}
		}
		if err := dbtx.AppendEvent(ctx, tx, "checkpoint_removed", project, "command", settled.CommandID, nil, map[string]any{
			"run_id": settled.RunID, "store_id": settled.StoreID, "file": file, "bytes": settled.Bytes}); err != nil {
			return err
		}
	case RemovalKept:
		if err := keepRemovalTx(ctx, tx, settled, settled.Reason, project, t); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func keepRemovalTx(ctx context.Context, tx *sql.Tx, settled CheckpointRemovalSettled, why string, project *string, t string) error {
	if err := checkTransition(recRemoval, RemovalRemoving, RemovalKept); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE checkpoint_removals SET state='kept',problem=$1,updated_at=$2 WHERE command_id=$3 AND run_id=$4 AND store_id=$5`,
		dbtx.Nullable(why), t, settled.CommandID, settled.RunID, settled.StoreID); err != nil {
		return err
	}
	return dbtx.AppendEvent(ctx, tx, "checkpoint_kept", project, "command", settled.CommandID, nil, map[string]any{
		"run_id": settled.RunID, "store_id": settled.StoreID, "reason": why})
}

func RemovedCheckpointFilesTx(ctx context.Context, q dbtx.Queryer, runID, storeID string) ([]string, error) {
	var files []string
	err := dbtx.EachRow(ctx, q, `SELECT DISTINCT path FROM checkpoint_removals WHERE run_id=$1 AND store_id=$2 AND state='removed' ORDER BY path`, []any{runID, storeID}, func(rows *sql.Rows) error {
		var f string
		if err := rows.Scan(&f); err != nil {
			return err
		}
		files = append(files, f)
		return nil
	})
	return files, err
}

func settleRemovalsBeforePackTx(ctx context.Context, tx *sql.Tx, runID, storeID, projectID string) (bool, error) {
	type pending struct {
		commandID string
		claimed   bool
	}
	var found []pending
	err := dbtx.EachRow(ctx, tx, `SELECT command_id,claimed_at IS NOT NULL FROM checkpoint_removals WHERE run_id=$1 AND store_id=$2 AND state='removing' ORDER BY command_id FOR UPDATE`,
		[]any{runID, storeID}, func(rows *sql.Rows) error {
			var p pending
			if err := rows.Scan(&p.commandID, &p.claimed); err != nil {
				return err
			}
			found = append(found, p)
			return nil
		})
	if err != nil {
		return false, err
	}
	removing := false
	t := dbtx.Now()
	for _, p := range found {
		if p.claimed {
			removing = true
			continue
		}
		settled := CheckpointRemovalSettled{CommandID: p.commandID, RunID: runID, StoreID: storeID}
		if err := keepRemovalTx(ctx, tx, settled, "the run ended before it was removed: it is in the run's output", &projectID, t); err != nil {
			return false, err
		}
	}
	return removing, nil
}
