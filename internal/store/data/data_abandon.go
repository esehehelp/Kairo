package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"kairo/internal/store/dbtx"
)

var ErrNotAbandonable = errors.New("not an import waiting to be packed")

var ErrPackAbandoned = errors.New("abandoned, not to be recorded as packed")

func (s *Store) AbandonPack(ctx context.Context, executorID, objectID, reason string) error {
	return s.abandonImport(ctx, objectID, executorID, reason, "executor "+executorID)
}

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
	gone := executorID != "" && (kind == ObjectOutput || kind == ObjectScratch)
	superseded := false
	if executorID != "" && kind == ObjectRunSnapshot {
		if err = tx.QueryRowContext(ctx, `SELECT `+supersededSnapshot("d")+` FROM data_objects d WHERE d.id=$1`, objectID).Scan(&superseded); err != nil {
			return err
		}
	}
	switch {
	case executorID != "" && owner != executorID:
		return fmt.Errorf("%w: object %s is packed by executor %s, not %s", ErrNotAbandonable, objectID, owner, executorID)
	case state == "abandoned":
		return tx.Commit()
	case kind != ObjectImport && !gone && !superseded || state != "packing":
		return fmt.Errorf("%w: object %s is a %s object, %s", ErrNotAbandonable, objectID, kind, state)
	}
	if executorID != "" {
		if superseded {
			reason = "superseded: " + reason
		} else {
			reason = "source gone: " + reason
		}
	}
	t := dbtx.Now()
	settled, event := SourceKept, "import_abandoned"
	switch {
	case superseded:
		event = "pack_abandoned"
	case kind != ObjectImport:
		settled, event = SourceDeleted, "pack_abandoned"
	}
	if err := errors.Join(checkTransition(recObject, state, "abandoned"), checkTransition(recSource, sourceState, settled)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET state='abandoned',source_state=$1,source_reason=$2,updated_at=$3,pack_problem=NULL,pack_problem_at=NULL WHERE id=$4`, settled, reason, t, objectID); err != nil {
		return err
	}
	if err = dbtx.AppendEvent(ctx, tx, event, projectID, "object", objectID, nil, map[string]any{"reason": reason, "actor": actor}); err != nil {
		return err
	}
	return tx.Commit()
}
