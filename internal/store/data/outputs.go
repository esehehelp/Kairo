package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

// A run's output directory is where its attempts write what is to be kept:
// <root>/outputs/<run id> on a volatile store of the executor launching the
// attempt, handed to it as KAIRO_OUTPUT_DIR. A run is an execution with the
// continuations that follow it (RunIDTx: after a suspend, and after its
// attempt was lost), so a run suspended and continued finds what it wrote
// there before (its checkpoint: /kairo/output in its container), and a rerun
// or another Task never writes into another run's directory. A continuation
// planned onto another node has the directory brought there first, and a
// rerun from a checkpoint the output of the run that published it
// (outputlandings.go). It is recorded here (run_outputs) once checked against
// the store's declaration, and measured by its executor's reports. Once the
// run has ended it is packed, copied to a durable store and deleted.

// RunOutput is a run's output directory as an executor made it (or found it
// made) for an attempt it is launching.
type RunOutput struct {
	AttemptID  string `json:"attempt_id"`
	LeaseID    string `json:"lease_id"`
	Epoch      int64  `json:"epoch"`
	RunID      string `json:"run_id"`
	StoreID    string `json:"store_id"`
	ExecutorID string `json:"executor_id"`
	Root       string `json:"root"`
	Path       string `json:"path"`
}

// A run starts at the latest execution that is not a continuation (of
// either kind: reason continuation or loss_continuation), or at the
// execution itself for direct work. The ranks of a gang (when there were
// gangs: their rows stay) shared the leader's run but had separate output
// directories. Keep writes and lookups in step.
const ExecutionRunJoins = `
	LEFT JOIN gang_members gm ON gm.execution_id=e.id
	LEFT JOIN execution_gangs g ON g.id=gm.gang_id
	LEFT JOIN orchestration_task_executions o ON o.execution_id=COALESCE(g.leader_execution_id,e.id)` + TaskRunStartJoin

const TaskRunStartJoin = `
	LEFT JOIN LATERAL (
		SELECT s.execution_id FROM orchestration_task_executions s
		WHERE s.task_scope_id=o.task_scope_id AND s.execution_ordinal<=o.execution_ordinal AND s.reason NOT IN('continuation','loss_continuation')
		ORDER BY s.execution_ordinal DESC LIMIT 1
	) run_start ON true`

const ExecutionRunID = `COALESCE(run_start.execution_id,g.leader_execution_id,e.id) || CASE WHEN gm.rank>0 THEN '-rank' || gm.rank::text ELSE '' END`

func RunIDTx(ctx context.Context, q dbtx.Queryer, executionID string) (string, error) {
	var runID string
	err := q.QueryRowContext(ctx, `SELECT `+ExecutionRunID+` FROM execution_requests e`+ExecutionRunJoins+` WHERE e.id=$1`, executionID).Scan(&runID)
	if errors.Is(err, sql.ErrNoRows) {
		return executionID, nil
	}
	return runID, err
}

// OutputOwnership says why path is not, as declared now, the output
// directory of runID on the volatile store storeID of node nodeID with root
// root ("" when it is): scratchOwnership's rules, for <root>/outputs/<run id>.
func OutputOwnership(declared []machine.Store, nodeID, storeID, root, path, runID string) string {
	var store *machine.Store
	for i := range declared {
		if declared[i].ID == storeID {
			store = &declared[i]
		}
	}
	switch {
	case store == nil:
		return "store " + storeID + " is no longer declared"
	case store.Class != machine.StoreVolatile:
		return "store " + storeID + " is no longer volatile"
	case store.Node != nodeID:
		return "store " + storeID + " is no longer on node " + nodeID
	case store.Root != root:
		return "store " + storeID + " has moved from " + root + " to " + store.Root
	case !machine.IsOutputDir(path, root, runID):
		return path + " is not the run's output directory under " + root
	}
	for _, other := range declared {
		if other.ID != storeID && other.Node == nodeID && machine.RootsOverlap(path, other.Root) {
			return path + " overlaps store " + other.ID + " (" + other.Class + ", " + other.Root + ")"
		}
	}
	return ""
}

// RecordRunOutput records the output directory an executor made, or found
// made, for an attempt it is launching (authorized, not started): the
// attempt's run (RunIDTx), on a volatile store of the attempt's node in the
// executor's namespace, at the store's declared root, at
// <root>/outputs/<run id>. The run's directory on that store is recorded
// once; each later attempt of the run that gets it is noted on it. Repeating
// the same record is no error.
func (s *Store) RecordRunOutput(ctx context.Context, out RunOutput) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = dbtx.ValidateEpoch(ctx, tx, out.AttemptID, out.LeaseID, out.Epoch); err != nil {
		return err
	}
	var attemptState, executorID, executionID, nodeID string
	if err = tx.QueryRowContext(ctx, `SELECT a.state,a.executor_id,a.execution_id,x.node_id FROM attempts a JOIN executors x ON x.id=a.executor_id WHERE a.id=$1`, out.AttemptID).Scan(&attemptState, &executorID, &executionID, &nodeID); err != nil {
		return err
	}
	runID, err := RunIDTx(ctx, tx, executionID)
	if err != nil {
		return err
	}
	if runID != out.RunID {
		return fmt.Errorf("attempt %s runs in run %s, not %s", out.AttemptID, runID, out.RunID)
	}
	var existing, state string
	var lastAttempt sql.NullString // none yet for a directory landed there (outputlandings.go)
	err = tx.QueryRowContext(ctx, `SELECT path,last_attempt_id,state FROM run_outputs WHERE run_id=$1 AND store_id=$2`, out.RunID, out.StoreID).Scan(&existing, &lastAttempt, &state)
	found := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// Once packed (or deleted after its copy), a run's directory takes no
	// more writes: what came after would be deleted without a copy.
	var packed bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM data_objects WHERE kind='output' AND source_id=$1 AND store_id=$2)`, out.RunID, out.StoreID).Scan(&packed); err != nil {
		return err
	}
	if packed || state == SourceDeleted {
		return fmt.Errorf("%w: run %s's output directory on %s is packed already", dbtx.ErrStaleEpoch, out.RunID, out.StoreID)
	}
	if found && existing != out.Path {
		return fmt.Errorf("run %s already has output directory %s on store %s", out.RunID, existing, out.StoreID)
	}
	if found && lastAttempt.String == out.AttemptID {
		return tx.Commit()
	}
	// moved to another store (outputlandings.go): the run's directory is
	// there now, not this one, which goes
	if state == "moved" {
		return fmt.Errorf("%w: run %s's output directory on %s has moved to another store", dbtx.ErrStaleEpoch, out.RunID, out.StoreID)
	}
	if attemptState != "authorized" {
		return fmt.Errorf("%w: attempt %s is %s, not about to launch", dbtx.ErrStaleEpoch, out.AttemptID, attemptState)
	}
	if executorID != out.ExecutorID {
		return fmt.Errorf("attempt %s is not executor %s's", out.AttemptID, out.ExecutorID)
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	var store *machine.Store
	for i := range declared {
		if declared[i].ID == out.StoreID {
			store = &declared[i]
		}
	}
	if store == nil {
		return fmt.Errorf("%w: store %s", dbtx.ErrNotFound, out.StoreID)
	}
	if store.Executor != "" && store.Executor != out.ExecutorID {
		return fmt.Errorf("store %s is in executor %s's namespace, not %s's", store.ID, store.Executor, out.ExecutorID)
	}
	if why := OutputOwnership(declared, nodeID, out.StoreID, out.Root, out.Path, out.RunID); why != "" {
		return fmt.Errorf("output directory of run %s refused: %s", out.RunID, why)
	}
	t := dbtx.Now()
	if found {
		// Made again (or found) for this attempt: there again if it was missing.
		if err := checkTransition(recRunOutput, state, "active"); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE run_outputs SET last_attempt_id=$1,state='active',missing_at=NULL,updated_at=$2 WHERE run_id=$3 AND store_id=$4`, out.AttemptID, t, out.RunID, out.StoreID); err != nil {
			return err
		}
	} else {
		if err := checkMade(recRunOutput, "active"); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO run_outputs(run_id,store_id,executor_id,root,path,state,last_attempt_id,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'active',$6,$7,$8)`,
			out.RunID, out.StoreID, out.ExecutorID, out.Root, out.Path, out.AttemptID, t, t); err != nil {
			return err
		}
	}
	projectID, err := dbtx.ExecutionProject(ctx, tx, executionID)
	if err != nil {
		return err
	}
	event := "output_created"
	if found {
		event = "output_reused"
	}
	if err = dbtx.AppendEvent(ctx, tx, event, &projectID, "attempt", out.AttemptID, &out.Epoch, map[string]any{"run_id": out.RunID, "store_id": out.StoreID, "path": out.Path}); err != nil {
		return err
	}
	return tx.Commit()
}
