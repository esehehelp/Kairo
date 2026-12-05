package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

type AttemptScratch struct {
	AttemptID  string `json:"attempt_id"`
	LeaseID    string `json:"lease_id"`
	Epoch      int64  `json:"epoch"`
	StoreID    string `json:"store_id"`
	ExecutorID string `json:"executor_id"`
	Root       string `json:"root"`
	Path       string `json:"path"`
}

const (
	ScratchDelete = "delete"
	ScratchKeep   = "keep"
	ScratchLeave  = "leave"
)

const ScratchDeleting = "deleting"

type ScratchSettlement struct {
	AttemptID string `json:"attempt_id"`
	StoreID   string `json:"store_id"`
	Root      string `json:"root"`
	Path      string `json:"path"`
	Action    string `json:"action"`
	Reason    string `json:"reason"`
}

type ScratchSettled struct {
	AttemptID string `json:"attempt_id"`
	State     string `json:"state"`
	Bytes     *int64 `json:"bytes,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

var ErrScratchKept = errors.New("the scratch is kept, not deleted")

func scratchOwnership(declared []machine.Store, nodeID, storeID, root, path, attemptID string) string {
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
	case !machine.IsScratchDir(path, root, attemptID):
		return path + " is not the attempt's scratch directory under " + root
	}
	for _, other := range declared {
		if other.ID != storeID && other.Node == nodeID && machine.RootsOverlap(path, other.Root) {
			return path + " overlaps store " + other.ID + " (" + other.Class + ", " + other.Root + ")"
		}
	}
	return ""
}

func (s *Store) RecordAttemptScratch(ctx context.Context, scratch AttemptScratch) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = dbtx.ValidateEpoch(ctx, tx, scratch.AttemptID, scratch.LeaseID, scratch.Epoch); err != nil {
		return err
	}
	var attemptState, executorID, executionID, nodeID string
	if err = tx.QueryRowContext(ctx, `SELECT a.state,a.executor_id,a.execution_id,x.node_id FROM attempts a JOIN executors x ON x.id=a.executor_id WHERE a.id=$1`, scratch.AttemptID).Scan(&attemptState, &executorID, &executionID, &nodeID); err != nil {
		return err
	}
	var existing string
	err = tx.QueryRowContext(ctx, `SELECT path FROM attempt_scratch WHERE attempt_id=$1`, scratch.AttemptID).Scan(&existing)
	if err == nil {
		if existing != scratch.Path {
			return fmt.Errorf("attempt %s already has scratch %s", scratch.AttemptID, existing)
		}
		return tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if attemptState != "authorized" {
		return fmt.Errorf("%w: attempt %s is %s, not about to launch", dbtx.ErrStaleEpoch, scratch.AttemptID, attemptState)
	}
	if executorID != scratch.ExecutorID {
		return fmt.Errorf("attempt %s is not executor %s's", scratch.AttemptID, scratch.ExecutorID)
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	var store *machine.Store
	for i := range declared {
		if declared[i].ID == scratch.StoreID {
			store = &declared[i]
		}
	}
	if store == nil {
		return fmt.Errorf("%w: store %s", dbtx.ErrNotFound, scratch.StoreID)
	}
	if store.Executor != "" && store.Executor != scratch.ExecutorID {
		return fmt.Errorf("store %s is in executor %s's namespace, not %s's", store.ID, store.Executor, scratch.ExecutorID)
	}
	if why := scratchOwnership(declared, nodeID, scratch.StoreID, scratch.Root, scratch.Path, scratch.AttemptID); why != "" {
		return fmt.Errorf("scratch of attempt %s refused: %s", scratch.AttemptID, why)
	}
	t := dbtx.Now()
	if err := checkMade(recScratch, "active"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO attempt_scratch(attempt_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'active',$6,$7)`,
		scratch.AttemptID, scratch.StoreID, scratch.ExecutorID, scratch.Root, scratch.Path, t, t); err != nil {
		return err
	}
	projectID, err := dbtx.ExecutionProject(ctx, tx, executionID)
	if err != nil {
		return err
	}
	if err = dbtx.AppendEvent(ctx, tx, "scratch_created", &projectID, "attempt", scratch.AttemptID, &scratch.Epoch, map[string]any{"store_id": scratch.StoreID, "path": scratch.Path}); err != nil {
		return err
	}
	return tx.Commit()
}

const reasonLost = "attempt lost"

type scratchOutcome struct {
	attemptState  string
	terminalCause sql.NullString
	exitCode      sql.NullInt64
	exitSignal    sql.NullString
	continuation  sql.NullString
	stoppedFor    sql.NullString
}

const scratchOutcomeColumns = `a.state,e.terminal_cause,a.exit_code,a.exit_signal,a.continuation_ref,
	CASE WHEN EXISTS(SELECT 1 FROM yield_terminations y WHERE y.attempt_id=a.id) THEN 'yield'
	WHEN EXISTS(SELECT 1 FROM quarantine_terminations q WHERE q.attempt_id=a.id) THEN 'quarantine' END`

func (o *scratchOutcome) targets() []any {
	return []any{&o.attemptState, &o.terminalCause, &o.exitCode, &o.exitSignal, &o.continuation, &o.stoppedFor}
}

func (o scratchOutcome) disposition() (bool, string) {
	switch {
	case o.attemptState == "lost" || o.terminalCause.String == "executor_identity_lost":
		return false, reasonLost
	case o.continuation.Valid:
		return true, "suspended with a published checkpoint"
	case o.stoppedFor.String == "yield":
		return true, "stopped by Kairo to make room"
	case o.stoppedFor.String == "quarantine":
		return true, "stopped by a quarantine"
	case !o.exitCode.Valid:
		return false, "no exit (the launch did not run)"
	case o.exitSignal.Valid && o.exitSignal.String != "":
		return false, "signal " + o.exitSignal.String
	case o.exitCode.Int64 != 0:
		return false, fmt.Sprintf("exit %d", o.exitCode.Int64)
	}
	return true, "exit 0"
}

func scratchAction(declared []machine.Store, nodeID, storeID, root, path, attemptID string, o scratchOutcome) (string, string) {
	remove, reason := o.disposition()
	if why := scratchOwnership(declared, nodeID, storeID, root, path, attemptID); why != "" {
		return ScratchLeave, reason + "; not touched: " + why
	}
	if remove {
		return ScratchDelete, reason
	}
	return ScratchKeep, reason
}

func (s *Store) ScratchToSettle(ctx context.Context, executorID string) ([]ScratchSettlement, error) {
	tx, err := s.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	out := []ScratchSettlement{}
	err = dbtx.EachRow(ctx, tx, `SELECT k.attempt_id,k.store_id,k.root,k.path,k.state,x.node_id,`+scratchOutcomeColumns+`
		FROM attempt_scratch k JOIN attempts a ON a.id=k.attempt_id JOIN execution_requests e ON e.id=a.execution_id JOIN executors x ON x.id=k.executor_id
		WHERE k.executor_id=$1 AND k.state IN('active','missing','deleting') AND k.settled_at IS NULL AND a.state IN('quiesced','lost') ORDER BY k.created_at,k.attempt_id`, []any{executorID}, func(rows *sql.Rows) error {
		var k ScratchSettlement
		var state, nodeID string
		var o scratchOutcome
		if err := rows.Scan(append([]any{&k.AttemptID, &k.StoreID, &k.Root, &k.Path, &state, &nodeID}, o.targets()...)...); err != nil {
			return err
		}
		if state == ScratchDeleting {
			_, k.Reason = o.disposition()
			k.Action = ScratchDelete
		} else {
			k.Action, k.Reason = scratchAction(declared, nodeID, k.StoreID, k.Root, k.Path, k.AttemptID, o)
		}
		out = append(out, k)
		return nil
	})
	return out, err
}

func (s *Store) SettleScratch(ctx context.Context, settled ScratchSettled) error {
	if settled.State != "deleted" && settled.State != "kept" && settled.State != ScratchDeleting {
		return fmt.Errorf("scratch is settled deleted or kept, or claimed deleting, not %q", settled.State)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var current, storeID, root, path, nodeID, executionID string
	var settledAt sql.NullString
	var epoch int64
	var o scratchOutcome
	err = tx.QueryRowContext(ctx, `SELECT k.state,k.settled_at,k.store_id,k.root,k.path,x.node_id,a.execution_id,a.coordination_epoch,`+scratchOutcomeColumns+`
		FROM attempt_scratch k JOIN attempts a ON a.id=k.attempt_id JOIN execution_requests e ON e.id=a.execution_id JOIN executors x ON x.id=k.executor_id
		WHERE k.attempt_id=$1`, settled.AttemptID).Scan(append([]any{&current, &settledAt, &storeID, &root, &path, &nodeID, &executionID, &epoch}, o.targets()...)...)
	if errors.Is(err, sql.ErrNoRows) {
		return dbtx.ErrNotFound
	}
	if err != nil {
		return err
	}
	if current == settled.State {
		return tx.Commit()
	}
	claimed := current == ScratchDeleting
	unsettled := current == "active" || current == "missing" && !settledAt.Valid
	if !claimed && !unsettled || o.attemptState != "quiesced" && o.attemptState != "lost" {
		return fmt.Errorf("%w: scratch %s of an attempt %s cannot be settled", dbtx.ErrStaleEpoch, current, o.attemptState)
	}
	var reason string
	if claimed {
		_, reason = o.disposition()
	} else {
		declared, err := DeclaredStores(ctx, tx)
		if err != nil {
			return err
		}
		var action string
		action, reason = scratchAction(declared, nodeID, storeID, root, path, settled.AttemptID, o)
		switch {
		case settled.State == ScratchDeleting && action != ScratchDelete:
			return fmt.Errorf("%w (%s)", ErrScratchKept, reason)
		case settled.State == "deleted":
			return fmt.Errorf("scratch of attempt %s is deleted only once claimed (%s)", settled.AttemptID, ScratchDeleting)
		}
	}
	t := dbtx.Now()
	if settled.State == ScratchDeleting {
		if err := checkTransition(recScratch, current, ScratchDeleting); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE attempt_scratch SET state=$1,updated_at=$2,missing_at=NULL WHERE attempt_id=$3`, ScratchDeleting, t, settled.AttemptID); err != nil {
			return err
		}
		return tx.Commit()
	}
	if settled.Reason != "" {
		reason = settled.Reason
	}
	if err := checkTransition(recScratch, current, settled.State); err != nil {
		return err
	}
	if settled.State == "deleted" {
		var freed int64
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE($2,bytes,0) FROM attempt_scratch WHERE attempt_id=$1`, settled.AttemptID, settled.Bytes).Scan(&freed); err != nil {
			return err
		}
		if err = requestTrimTx(ctx, tx, nodeID, freed, t); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE attempt_scratch SET state=$1,bytes=COALESCE($2,bytes),reason=$3,settled_at=$4,updated_at=$5,missing_at=NULL WHERE attempt_id=$6`,
		settled.State, settled.Bytes, reason, t, t, settled.AttemptID); err != nil {
		return err
	}
	projectID, err := dbtx.ExecutionProject(ctx, tx, executionID)
	if err != nil {
		return err
	}
	if err = dbtx.AppendEvent(ctx, tx, "scratch_"+settled.State, &projectID, "attempt", settled.AttemptID, &epoch, map[string]any{"reason": reason, "bytes": settled.Bytes}); err != nil {
		return err
	}
	return tx.Commit()
}
