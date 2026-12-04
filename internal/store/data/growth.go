package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const growthWindow = time.Hour

const growthQuery = `SELECT resource_id,COALESCE(MAX(peak-free_bytes),0)::bigint FROM (
	SELECT h.resource_id,h.free_bytes,MAX(h.free_bytes) OVER (PARTITION BY h.resource_id ORDER BY h.sampled_at ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS peak
	FROM resource_history h JOIN resource_instances r ON r.id=h.resource_id
	WHERE r.kind='disk' AND h.sampled_at>$1::timestamptz AND h.free_bytes IS NOT NULL %s) g GROUP BY resource_id`

func DiskGrowthsTx(ctx context.Context, q dbtx.Queryer, at time.Time) (map[string]int64, error) {
	out := map[string]int64{}
	err := dbtx.EachRow(ctx, q, fmt.Sprintf(growthQuery, ""), []any{at.Add(-growthWindow).UTC().Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
		var id string
		var growth int64
		if err := rows.Scan(&id, &growth); err != nil {
			return err
		}
		out[id] = max(growth, 0)
		return nil
	})
	return out, err
}

func StoreGrowthTx(ctx context.Context, q dbtx.Queryer, d machine.Store, at time.Time) (int64, error) {
	var resourceID string
	err := q.QueryRowContext(ctx, `SELECT id FROM resource_instances WHERE node_id=$1 AND kind='disk' AND stable_identity=$2 ORDER BY id LIMIT 1`, d.Node, d.Filesystem).Scan(&resourceID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var id string
	var growth int64
	err = q.QueryRowContext(ctx, fmt.Sprintf(growthQuery, "AND h.resource_id=$2"), at.Add(-growthWindow).UTC().Format(time.RFC3339Nano), resourceID).Scan(&id, &growth)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return max(growth, 0), err
}

func LeaveFreeTx(ctx context.Context, q dbtx.Queryer, d machine.Store, at time.Time) (int64, error) {
	growth, err := StoreGrowthTx(ctx, q, d, at)
	if err != nil {
		return 0, err
	}
	return max(d.ReserveFreeBytes, MinFetchHeadroom) + growth, nil
}
