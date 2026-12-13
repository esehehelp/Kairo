package data

import (
	"context"
	"database/sql"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const manualFetchFor = 12 * time.Hour

func askManualFetchTx(ctx context.Context, tx *sql.Tx, objectID, node string) error {
	t := time.Now().UTC()
	_, err := tx.ExecContext(ctx, `INSERT INTO manual_fetches(object_id,node_id,until,created_at) VALUES($1,$2,$3,$4)
		ON CONFLICT(object_id,node_id) DO UPDATE SET until=excluded.until`, objectID, node, t.Add(manualFetchFor).Format(time.RFC3339Nano), t.Format(time.RFC3339Nano))
	return err
}

func readyOnNodeTx(ctx context.Context, q dbtx.Queryer, objectID, node string) (bool, error) {
	var ready bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM object_placements p JOIN executors x ON x.id=p.executor_id WHERE p.object_id=$1 AND x.node_id=$2 AND p.state='ready')`, objectID, node).Scan(&ready)
	return ready, err
}

func bringManualFetchesTx(ctx context.Context, tx *sql.Tx, declared []machine.Store, wanted map[string]bool) error {
	now := dbtx.Now()
	if _, err := tx.ExecContext(ctx, `DELETE FROM manual_fetches WHERE until::timestamptz<$1::timestamptz`, now); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM manual_fetches m WHERE EXISTS(SELECT 1 FROM object_placements p JOIN executors x ON x.id=p.executor_id
		WHERE p.object_id=m.object_id AND x.node_id=m.node_id AND p.state='ready')`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM manual_fetches m WHERE EXISTS(SELECT 1 FROM data_objects d JOIN project_removals r ON r.project_scope_id=d.project_scope_id
		WHERE d.id=m.object_id)`); err != nil {
		return err
	}
	type asked struct{ objectID, node string }
	var all []asked
	err := dbtx.EachRow(ctx, tx, `SELECT object_id,node_id FROM manual_fetches ORDER BY created_at,object_id,node_id`, nil, func(rows *sql.Rows) error {
		var a asked
		if err := rows.Scan(&a.objectID, &a.node); err != nil {
			return err
		}
		all = append(all, a)
		return nil
	})
	if err != nil {
		return err
	}
	for _, a := range all {
		brought, err := bringTemporalTx(ctx, tx, declared, a.objectID, a.node)
		if err != nil {
			return err
		}
		if brought {
			wanted[a.objectID] = true
		}
	}
	return nil
}

func manualFetchAskedTx(ctx context.Context, q dbtx.Queryer, objectID, node string) (bool, error) {
	var asked bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM manual_fetches WHERE object_id=$1 AND node_id=$2 AND until::timestamptz>=$3::timestamptz)`, objectID, node, dbtx.Now()).Scan(&asked)
	return asked, err
}
