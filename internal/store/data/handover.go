package data

import (
	"context"
	"database/sql"

	"kairo/internal/store/dbtx"
)

func HandOverRetiredDataTx(ctx context.Context, tx *sql.Tx, nodeID string) (int64, error) {
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return 0, err
	}
	const retired = `(SELECT id FROM executors WHERE node_id=$1 AND NOT enabled)`
	statements := []string{
		`UPDATE data_objects SET executor_id=$2 WHERE store_id=$3 AND executor_id IN ` + retired + `
			AND (state='packing' OR state='packed' AND (source_state IN('present','deleting','evicting') OR transfer_state IS NOT NULL))`,
		`UPDATE run_outputs SET executor_id=$2 WHERE store_id=$3 AND executor_id IN ` + retired + ` AND state='active'`,
		`UPDATE attempt_scratch SET executor_id=$2 WHERE store_id=$3 AND executor_id IN ` + retired + `
			AND settled_at IS NULL AND state IN('active','missing','deleting','kept')`,
		`UPDATE output_landings SET executor_id=$2 WHERE store_id=$3 AND executor_id IN ` + retired + ` AND state NOT IN('done','failed')`,
		`UPDATE object_placements SET executor_id=$2 WHERE store_id=$3 AND executor_id IN ` + retired,
		`UPDATE raw_placements SET executor_id=$2 WHERE store_id=$3 AND executor_id IN ` + retired,
		`UPDATE project_caches SET executor_id=$2 WHERE store_id=$3 AND executor_id IN ` + retired,
		`UPDATE checkpoint_removals SET executor_id=$2 WHERE store_id=$3 AND executor_id IN ` + retired + ` AND state='removing'`,
	}
	var moved int64
	for _, s := range declared {
		if s.Node != nodeID {
			continue
		}
		server, found, err := storeServerTx(ctx, tx, s)
		if err != nil {
			return moved, err
		}
		if !found {
			continue
		}
		for _, q := range statements {
			result, err := tx.ExecContext(ctx, q, nodeID, server.id, s.ID)
			if err != nil {
				return moved, err
			}
			n, _ := result.RowsAffected()
			moved += n
		}
	}
	if moved > 0 {
		if err := dbtx.AppendEvent(ctx, tx, "data_handed_over", nil, "node", nodeID, nil, map[string]any{"records": moved}); err != nil {
			return moved, err
		}
	}
	return moved, nil
}
