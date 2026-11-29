package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

// Once a data object's copy on a durable store is verified, what it was made
// from goes: the run's output directory or the kept scratch, and the pack and
// file list made of it, deleted by the executor that packed it, only while
// the declaration still makes the directory Kairo's. As for scratch, the
// executor first claims the deletion (source_state deleting, taken only while
// it may be deleted now); until it is settled deleted, or kept when the
// deletion is refused for safety, a machine declaration under which the
// directory would no longer be Kairo's is refused. A deletion on a node asks
// its host's controller to trim it (trims.go).

// Source states of a data object (ObjectDeletion.State).
const (
	SourceDeleting = "deleting"
	SourceDeleted  = "deleted"
	SourceKept     = "kept"
)

// DeletionOrder is a source its executor is to delete now: the directory of
// Kind and SourceID under Root of StoreID, and the object's pack and list.
// An imported directory (kind import) is Path itself, deleted only with
// DeleteSource (without it only the pack goes and the source is kept).
type DeletionOrder struct {
	ObjectID     string `json:"object_id"`
	Kind         string `json:"kind"`
	SourceID     string `json:"source_id"`
	StoreID      string `json:"store_id"`
	Root         string `json:"root"`
	Path         string `json:"path"`
	DeleteSource bool   `json:"delete_source,omitempty"`
	// Released: an operator released the source, kept once (kairo data
	// release): it is removed without being checked against its pack.
	Released bool `json:"released,omitempty"`
}

// ObjectDeletion is what an executor did with a source: claimed it
// (SourceDeleting), deleted it, or kept it (Reason: why the deletion was
// refused).
type ObjectDeletion struct {
	ObjectID   string `json:"object_id"`
	ExecutorID string `json:"executor_id"`
	State      string `json:"state"`
	Reason     string `json:"reason,omitempty"`
}

// sourceOwnership is scratchOwnership, outputOwnership or importOwnership
// by the object's kind.
func sourceOwnership(declared []machine.Store, kind, nodeID, storeID, root, path, sourceID string) string {
	switch kind {
	case ObjectScratch:
		return scratchOwnership(declared, nodeID, storeID, root, path, sourceID)
	case ObjectImport:
		return importOwnership(declared, nodeID, storeID, root, path)
	case ObjectRunSnapshot:
		return OutputOwnership(declared, nodeID, storeID, root, path, RunOfSnapshot(sourceID))
	case ObjectOutputMove:
		return OutputOwnership(declared, nodeID, storeID, root, path, runOfMove(sourceID))
	}
	return OutputOwnership(declared, nodeID, storeID, root, path, sourceID)
}

// goodCopyTx reports whether an object has a copy its source may be deleted
// for: verified, not found damaged since, and on a store still declared
// durable at the root it was made at.
func goodCopyTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, objectID string) (bool, error) {
	good := false
	err := dbtx.EachRow(ctx, q, `SELECT store_id,root FROM object_copies WHERE object_id=$1 AND state='verified' AND check_problem IS NULL`, []any{objectID}, func(rows *sql.Rows) error {
		var storeID, root string
		if err := rows.Scan(&storeID, &root); err != nil {
			return err
		}
		for _, d := range declared {
			good = good || d.ID == storeID && d.Class == machine.StoreDurable && d.Root == root
		}
		return nil
	})
	return good, err
}

// DeletionsToMake is what an executor is to delete now: the sources of its
// objects with a good copy (goodCopyTx) that the declaration still makes
// Kairo's, and those it has claimed (the declaration cannot have changed under
// them).
func (s *Store) DeletionsToMake(ctx context.Context, executorID string) ([]DeletionOrder, error) {
	tx, err := s.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	type row struct {
		order         DeletionOrder
		state, nodeID string
	}
	var rows []row
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.kind,d.source_id,d.store_id,d.root,d.source_path,d.delete_source,d.source_state,x.node_id,COALESCE(d.source_reason,'') FROM data_objects d JOIN executors x ON x.id=d.executor_id
		WHERE d.executor_id=$1 AND d.state='packed' AND d.source_state IN('present','deleting')
		AND EXISTS(SELECT 1 FROM object_copies c WHERE c.object_id=d.id AND c.state='verified') ORDER BY d.packed_at,d.id`, []any{executorID}, func(r *sql.Rows) error {
		var x row
		var reason string
		if err := r.Scan(&x.order.ObjectID, &x.order.Kind, &x.order.SourceID, &x.order.StoreID, &x.order.Root, &x.order.Path, &x.order.DeleteSource, &x.state, &x.nodeID, &reason); err != nil {
			return err
		}
		x.order.Released = strings.HasPrefix(reason, ReleasedPrefix)
		rows = append(rows, x)
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := []DeletionOrder{}
	for _, x := range rows {
		o := x.order
		if x.state != SourceDeleting {
			if sourceOwnership(declared, o.Kind, x.nodeID, o.StoreID, o.Root, o.Path, o.SourceID) != "" {
				continue
			}
			// read in place by an input someone still waits to read
			if o.Kind != ObjectScratch && (o.Kind != ObjectImport || o.DeleteSource) {
				pinned, err := PinnedSourceTx(ctx, tx, o.ObjectID)
				if err != nil {
					return nil, err
				}
				if pinned != "" {
					continue
				}
			}
			good, err := goodCopyTx(ctx, tx, declared, o.ObjectID)
			if err != nil {
				return nil, err
			}
			if !good {
				continue
			}
		}
		out = append(out, o)
	}
	return out, nil
}

// SettleDeletion records what an executor did with a source: the claim it
// makes before deleting (taken only while it may be deleted now: a verified
// copy, the declaration making it Kairo's), its deletion (only once claimed),
// or keeping it. Settling it again the same way is no error. A deletion marks
// the run's output directory or the scratch deleted and asks for the node to
// be trimmed.
func (s *Store) SettleDeletion(ctx context.Context, settled ObjectDeletion) error {
	switch settled.State {
	case SourceDeleting, SourceDeleted, SourceKept:
	default:
		return fmt.Errorf("a source is claimed deleting, deleted or kept, not %q", settled.State)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var executorID, kind, sourceID, storeID, root, path, state, nodeID string
	var deleteSource bool
	var projectID sql.NullString
	var bytes sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT d.executor_id,d.kind,d.source_id,d.store_id,d.root,d.source_path,d.delete_source,d.source_state,x.node_id,d.project_scope_id,
		COALESCE(d.content_bytes,0)+COALESCE(d.pack_bytes,0)
		FROM data_objects d JOIN executors x ON x.id=d.executor_id WHERE d.id=$1 FOR UPDATE OF d`, settled.ObjectID).
		Scan(&executorID, &kind, &sourceID, &storeID, &root, &path, &deleteSource, &state, &nodeID, &projectID, &bytes)
	if errors.Is(err, sql.ErrNoRows) {
		return dbtx.ErrNotFound
	}
	if err != nil {
		return err
	}
	if executorID != settled.ExecutorID {
		return fmt.Errorf("object %s is executor %s's, not %s's", settled.ObjectID, executorID, settled.ExecutorID)
	}
	if state == settled.State {
		return tx.Commit()
	}
	switch settled.State {
	case SourceDeleting:
		declared, err := DeclaredStores(ctx, tx)
		if err != nil {
			return err
		}
		good, err := goodCopyTx(ctx, tx, declared, settled.ObjectID)
		if err != nil {
			return err
		}
		if state != "present" || !good {
			return fmt.Errorf("%w: object %s's source is %s, a good copy %v: not to be deleted", dbtx.ErrStaleEpoch, settled.ObjectID, state, good)
		}
		if kind == ObjectImport && !deleteSource {
			return fmt.Errorf("%w: object %s was imported without delete_source: its directory is not to be deleted", dbtx.ErrStaleEpoch, settled.ObjectID)
		}
		if kind == ObjectRunSnapshot {
			return fmt.Errorf("%w: object %s is a run snapshot: its run's output directory is not to be deleted", dbtx.ErrStaleEpoch, settled.ObjectID)
		}
		if why := sourceOwnership(declared, kind, nodeID, storeID, root, path, sourceID); why != "" {
			return fmt.Errorf("%w: object %s's source is not deleted: %s", dbtx.ErrStaleEpoch, settled.ObjectID, why)
		}
		// read in place by an input declared or launched since the order
		// was listed (a released source goes without the pack check, so
		// nothing else would keep it): not deleted now
		if kind != ObjectScratch && (kind != ObjectImport || deleteSource) {
			pinned, err := PinnedSourceTx(ctx, tx, settled.ObjectID)
			if err != nil {
				return err
			}
			if pinned != "" {
				return fmt.Errorf("%w: object %s's source is read in place (%s): not deleted now", dbtx.ErrStaleEpoch, settled.ObjectID, pinned)
			}
		}
	case SourceDeleted:
		if state != SourceDeleting {
			return fmt.Errorf("object %s's source is deleted only once claimed (%s), not while %s", settled.ObjectID, SourceDeleting, state)
		}
	case SourceKept:
		if state != "present" && state != SourceDeleting {
			return fmt.Errorf("object %s's source is %s", settled.ObjectID, state)
		}
	}
	t := dbtx.Now()
	deletedAt := any(nil)
	if settled.State == SourceDeleted {
		deletedAt = t
	}
	if err := checkTransition(recSource, state, settled.State); err != nil {
		return err
	}
	// a claim keeps the reason (a released source's, which its order says)
	if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET source_state=$1,source_reason=CASE WHEN $1='deleting' THEN source_reason ELSE $2 END,source_deleted_at=$3,updated_at=$4 WHERE id=$5`,
		settled.State, dbtx.Nullable(settled.Reason), deletedAt, t, settled.ObjectID); err != nil {
		return err
	}
	if settled.State == SourceDeleted {
		switch kind {
		case ObjectOutput:
			if err := checkRowsTransitionTx(ctx, tx, recRunOutput, "run_outputs", "run_id=$1 AND store_id=$2", "deleted", sourceID, storeID); err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `UPDATE run_outputs SET state='deleted',bytes=0,updated_at=$1 WHERE run_id=$2 AND store_id=$3`, t, sourceID, storeID)
		case ObjectScratch:
			if err := checkRowsTransitionTx(ctx, tx, recScratch, "attempt_scratch", "attempt_id=$1", "deleted", sourceID); err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `UPDATE attempt_scratch SET state='deleted',bytes=0,reason=COALESCE(reason,'')||'; deleted once copied to a durable store',updated_at=$1 WHERE attempt_id=$2`, t, sourceID)
		}
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO node_trims(node_id,requested_at,requested_bytes,updated_at) VALUES($1,$2,$3,$4)
			ON CONFLICT(node_id) DO UPDATE SET requested_at=excluded.requested_at,requested_bytes=node_trims.requested_bytes+excluded.requested_bytes,updated_at=excluded.updated_at`,
			nodeID, t, bytes.Int64, t); err != nil {
			return err
		}
	}
	if settled.State != SourceDeleting {
		var project *string
		if projectID.Valid {
			project = &projectID.String
		}
		if err = dbtx.AppendEvent(ctx, tx, "source_"+settled.State, project, "object", settled.ObjectID, nil, map[string]any{"kind": kind, "source_id": sourceID, "store_id": storeID, "path": path, "reason": settled.Reason}); err != nil {
			return err
		}
	}
	return tx.Commit()
}
