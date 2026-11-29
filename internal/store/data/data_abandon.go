package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"kairo/internal/store/dbtx"
)

// An import not packed yet is abandoned when its source is gone (its
// executor found no such file or directory: AbandonPack) or an operator
// cancels it (kairo data cancel: CancelImport). Nothing packs it any more;
// its source, which was never Kairo's, is settled kept (so the same path can
// be imported again). A pack already being made when it is cancelled is
// still recorded when it is done (RecordPack), and then copied like any.

// ErrNotAbandonable: the object is not an import waiting to be packed.
var ErrNotAbandonable = errors.New("not an import waiting to be packed")

// AbandonPack: executorID was to pack the import objectID and found its
// source gone (reason says how). A run's output directory or a failed
// attempt's scratch gone before it was packed (its disk dropped off its bus
// before it was written, say) is abandoned the same way: nothing is left to
// pack, and its source is settled deleted (gone from its path; Kairo did not
// delete it), with event pack_abandoned.
func (s *Store) AbandonPack(ctx context.Context, executorID, objectID, reason string) error {
	return s.abandonImport(ctx, objectID, executorID, "source gone: "+reason, "executor "+executorID)
}

// CancelImport: an operator (actor) abandons the import objectID before it is
// packed.
func (s *Store) CancelImport(ctx context.Context, objectID, actor string) error {
	return s.abandonImport(ctx, objectID, "", "cancelled by "+actor, actor)
}

func (s *Store) abandonImport(ctx context.Context, objectID, executorID, reason, actor string) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var kind, state, owner, sourceState string
	var projectID *string
	err = tx.QueryRowContext(ctx, `SELECT kind,state,executor_id,project_scope_id,source_state FROM data_objects WHERE id=$1 FOR UPDATE`, objectID).Scan(&kind, &state, &owner, &projectID, &sourceState)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: object %s", dbtx.ErrNotFound, objectID)
	}
	if err != nil {
		return err
	}
	// a directory of Kairo's gone before it was packed: only its executor
	// says so
	gone := executorID != "" && (kind == ObjectOutput || kind == ObjectScratch)
	switch {
	case executorID != "" && owner != executorID:
		return fmt.Errorf("%w: object %s is packed by executor %s, not %s", ErrNotAbandonable, objectID, owner, executorID)
	case state == "abandoned":
		return tx.Commit()
	case kind != ObjectImport && !gone || state != "packing":
		return fmt.Errorf("%w: object %s is a %s object, %s", ErrNotAbandonable, objectID, kind, state)
	}
	t := dbtx.Now()
	settled, event := SourceKept, "import_abandoned"
	if kind != ObjectImport {
		settled, event = SourceDeleted, "pack_abandoned"
	}
	if err := errors.Join(checkTransition(recObject, state, "abandoned"), checkTransition(recSource, sourceState, settled)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET state='abandoned',source_state=$1,source_reason=$2,updated_at=$3 WHERE id=$4`, settled, reason, t, objectID); err != nil {
		return err
	}
	if err = dbtx.AppendEvent(ctx, tx, event, projectID, "object", objectID, nil, map[string]any{"reason": reason, "actor": actor}); err != nil {
		return err
	}
	return tx.Commit()
}
