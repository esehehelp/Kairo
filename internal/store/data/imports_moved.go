package data

import (
	"context"
	"database/sql"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

// importMoveAfter: an import is moved only once it has waited this long, so
// one being packed (its store's free space falling as it writes) stays.
const ImportMoveAfter = 10 * time.Minute

// moveStuckImportsTx moves each import executorID is to pack on a store with
// no room (its free bytes, as last reported, under its reserve), or on one
// no longer a store of the node to pack on (being moved, undeclared), to the
// node's volatile store with the most room, if one has room (event
// import_moved): an import waiting for room it does not get keeps what reads
// it waiting for good (issue #53: 0.3 MB under a 12 GiB reserve). Only one
// that has waited importMoveAfter moves.
func moveStuckImportsTx(ctx context.Context, tx *sql.Tx, executorID string, declared []machine.Store) error {
	type waiting struct{ objectID, storeID, projectID string }
	var imports []waiting
	err := dbtx.EachRow(ctx, tx, `SELECT id,store_id,COALESCE(project_scope_id,'') FROM data_objects WHERE executor_id=$1 AND kind=$2 AND state='packing' AND created_at::timestamptz<$3::text::timestamptz ORDER BY created_at,id`,
		[]any{executorID, ObjectImport, time.Now().UTC().Add(-ImportMoveAfter).Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
			var w waiting
			if err := rows.Scan(&w.objectID, &w.storeID, &w.projectID); err != nil {
				return err
			}
			imports = append(imports, w)
			return nil
		})
	if err != nil || len(imports) == 0 {
		return err
	}
	me, err := ExecutorInfoTx(ctx, tx, executorID)
	if err != nil {
		return err
	}
	packers, err := placementStoresTx(ctx, tx, declared, me.nodeID)
	if err != nil || len(packers) == 0 {
		return err
	}
	stores := make([]machine.Store, len(packers))
	for i, p := range packers {
		stores[i] = p.store
	}
	room, err := fetchRoomTx(ctx, tx, stores, "")
	if err != nil {
		return err
	}
	best := packers[0]
	for _, p := range packers[1:] {
		if room[p.store.ID] > room[best.store.ID] {
			best = p
		}
	}
	for _, w := range imports {
		// room as reported, or not reported yet: it is packed where it is
		if room[w.storeID] > 0 || w.storeID == best.store.ID || room[best.store.ID] <= 0 {
			continue
		}
		result, err := tx.ExecContext(ctx, `UPDATE data_objects SET store_id=$1,root=$2,executor_id=$3,updated_at=$4 WHERE id=$5 AND state='packing'`,
			best.store.ID, best.store.Root, best.executor, dbtx.Now(), w.objectID)
		if err != nil {
			return err
		}
		if n, _ := result.RowsAffected(); n == 1 {
			var project *string
			if w.projectID != "" {
				project = &w.projectID
			}
			if err := dbtx.AppendEvent(ctx, tx, "import_moved", project, "object", w.objectID, nil, map[string]any{"from": w.storeID, "to": best.store.ID, "executor_id": best.executor}); err != nil {
				return err
			}
		}
	}
	return nil
}
