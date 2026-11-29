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

// Room for what runs (issues #48, #54): an attempt writes into the
// filesystem it runs on (its outputs, checkpoints, a stream's order state,
// its logs) without asking first, so a fetch, a pack or another task that
// took that room would make its next write fail with ENOSPC. Kairo keeps it
// free: a filesystem's growth is the largest fall of its free space within
// the last growthWindow (from the most free it had to the least it had
// after), what was seen written there in that time; the planner admits a
// disk reservation only above it (on top of the watermark), a fetch or a
// pack leaves it free (on top of the store's reserve), and a volatile store
// evicts to keep it free (on top of its floor).

// growthWindow is how far back a filesystem's growth is looked for.
const growthWindow = time.Hour

// growthQuery is the largest fall of each disk's free bytes since $1 in its
// history (store/hardware_history.go, a sample every HistoryInterval).
const growthQuery = `SELECT resource_id,COALESCE(MAX(peak-free_bytes),0)::bigint FROM (
	SELECT h.resource_id,h.free_bytes,MAX(h.free_bytes) OVER (PARTITION BY h.resource_id ORDER BY h.sampled_at ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS peak
	FROM resource_history h JOIN resource_instances r ON r.id=h.resource_id
	WHERE r.kind='disk' AND h.sampled_at>$1::timestamptz AND h.free_bytes IS NOT NULL %s) g GROUP BY resource_id`

// diskGrowthsTx is the growth of every disk with history, by resource id.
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

// storeGrowthTx is the growth of the filesystem store d is on (0 when that
// disk is not known or has no history).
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

// leaveFreeTx is what a fetch or a pack onto store d leaves free: its
// reserve_free_bytes (at least minFetchHeadroom) and its filesystem's
// growth.
func LeaveFreeTx(ctx context.Context, q dbtx.Queryer, d machine.Store, at time.Time) (int64, error) {
	growth, err := StoreGrowthTx(ctx, q, d, at)
	if err != nil {
		return 0, err
	}
	return max(d.ReserveFreeBytes, MinFetchHeadroom) + growth, nil
}
