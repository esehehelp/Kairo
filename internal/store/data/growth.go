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
	since := at.Add(-growthWindow).UTC()
	own, err := ownWritesTx(ctx, q, since)
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	err = dbtx.EachRow(ctx, q, fmt.Sprintf(growthQuery, ""), []any{since.Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
		var id string
		var growth int64
		if err := rows.Scan(&id, &growth); err != nil {
			return err
		}
		out[id] = max(growth-own[id], 0)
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
	since := at.Add(-growthWindow).UTC()
	var id string
	var growth int64
	err = q.QueryRowContext(ctx, fmt.Sprintf(growthQuery, "AND h.resource_id=$2"), since.Format(time.RFC3339Nano), resourceID).Scan(&id, &growth)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	own, err := ownWritesTx(ctx, q, since)
	if err != nil {
		return 0, err
	}
	return max(growth-own[resourceID], 0), nil
}

func ownWritesTx(ctx context.Context, q dbtx.Queryer, since time.Time) (map[string]int64, error) {
	at := since.Format(time.RFC3339Nano)
	own := map[string]int64{}
	add := func(rows *sql.Rows) error {
		var id string
		var n int64
		if err := rows.Scan(&id, &n); err != nil {
			return err
		}
		own[id] += max(n, 0)
		return nil
	}
	if err := dbtx.EachRow(ctx, q, `SELECT ri.id,COALESCE(SUM(LEAST(GREATEST(COALESCE(u.disk_written_bytes,0),0),li.quantity)),0)::bigint
		FROM lease_items li JOIN leases l ON l.id=li.lease_id JOIN executors x ON x.id=l.executor_id JOIN attempts a ON a.id=l.attempt_id
		LEFT JOIN attempt_usage u ON u.attempt_id=a.id
		JOIN resource_instances ri ON ri.kind='disk' AND (ri.id=li.resource_id OR li.resource_id IS NULL AND ri.node_id=x.node_id AND ri.stable_identity=li.filesystem)
		WHERE li.kind='disk' AND (a.exited_at IS NULL OR a.exited_at::timestamptz>$1::timestamptz)
		GROUP BY ri.id`, []any{at}, add); err != nil {
		return nil, err
	}
	byStore := map[string]int64{}
	addStore := func(rows *sql.Rows) error {
		var id string
		var n int64
		if err := rows.Scan(&id, &n); err != nil {
			return err
		}
		byStore[id] += max(n, 0)
		return nil
	}
	for _, query := range []string{
		`SELECT store_id,COALESCE(SUM(pack_bytes),0)::bigint FROM data_objects WHERE packed_at IS NOT NULL AND packed_at::timestamptz>$1::timestamptz GROUP BY store_id`,
		`SELECT c.store_id,COALESCE(SUM(o.pack_bytes),0)::bigint FROM object_copies c JOIN data_objects o ON o.id=c.object_id
			WHERE c.state='copying' OR c.verified_at IS NOT NULL AND c.verified_at::timestamptz>$1::timestamptz GROUP BY c.store_id`,
		`SELECT store_id,COALESCE(SUM(bytes),0)::bigint FROM object_placements WHERE state='fetching' OR ready_at IS NOT NULL AND ready_at::timestamptz>$1::timestamptz GROUP BY store_id`,
	} {
		if err := dbtx.EachRow(ctx, q, query, []any{at}, addStore); err != nil {
			return nil, err
		}
	}
	if len(byStore) == 0 {
		return own, nil
	}
	declared, err := DeclaredStores(ctx, q)
	if err != nil {
		return nil, err
	}
	type place struct{ node, filesystem string }
	written := map[place]int64{}
	for _, d := range declared {
		if n := byStore[d.ID]; n > 0 {
			written[place{d.Node, d.Filesystem}] += n
		}
	}
	if len(written) == 0 {
		return own, nil
	}
	err = dbtx.EachRow(ctx, q, `SELECT id,node_id,stable_identity FROM resource_instances WHERE kind='disk'`, nil, func(rows *sql.Rows) error {
		var id string
		var p place
		if err := rows.Scan(&id, &p.node, &p.filesystem); err != nil {
			return err
		}
		if n, ok := written[p]; ok {
			own[id] += n
			delete(written, p)
		}
		return nil
	})
	return own, err
}

func LeaveFreeTx(ctx context.Context, q dbtx.Queryer, d machine.Store, at time.Time) (int64, error) {
	growth, err := StoreGrowthTx(ctx, q, d, at)
	if err != nil {
		return 0, err
	}
	return max(d.ReserveFreeBytes, MinFetchHeadroom) + growth, nil
}

func PackLeaveFree(d machine.Store) int64 {
	return max(d.ReserveFreeBytes, MinFetchHeadroom)
}
