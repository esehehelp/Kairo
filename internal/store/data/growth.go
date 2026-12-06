package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"kairo/internal/config"
	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const growthWindow = time.Hour

const growthQuery = `SELECT resource_id,COALESCE(MAX(peak-free_bytes),0)::bigint FROM (
	SELECT h.resource_id,h.free_bytes,MAX(h.free_bytes) OVER (PARTITION BY h.resource_id ORDER BY h.sampled_at ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS peak
	FROM resource_history h JOIN resource_instances r ON r.id=h.resource_id
	WHERE r.kind='disk' AND h.sampled_at>$1::timestamptz AND h.free_bytes IS NOT NULL %s) g GROUP BY resource_id`

const growthCacheLife = 5 * time.Second

type growthCache struct {
	mu     sync.Mutex
	at     time.Time
	growth map[string]int64
}

type growthCacheKey struct{}

func (s *Store) WithGrowthCache(ctx context.Context) context.Context {
	return context.WithValue(ctx, growthCacheKey{}, s.growth)
}

func cachedGrowthsTx(ctx context.Context, q dbtx.Queryer, at time.Time) (map[string]int64, bool, error) {
	c, _ := ctx.Value(growthCacheKey{}).(*growthCache)
	if c == nil {
		return nil, false, nil
	}
	c.mu.Lock()
	growth, fresh := c.growth, time.Since(c.at) < growthCacheLife
	c.mu.Unlock()
	if growth != nil && fresh {
		return growth, true, nil
	}
	growth, err := diskGrowthsTx(ctx, q, at)
	if err != nil {
		return nil, false, err
	}
	c.mu.Lock()
	c.growth, c.at = growth, time.Now()
	c.mu.Unlock()
	return growth, true, nil
}

func DiskGrowthsTx(ctx context.Context, q dbtx.Queryer, at time.Time) (map[string]int64, error) {
	growth, cached, err := cachedGrowthsTx(ctx, q, at)
	if err != nil || cached {
		return maps.Clone(growth), err
	}
	return diskGrowthsTx(ctx, q, at)
}

func diskGrowthsTx(ctx context.Context, q dbtx.Queryer, at time.Time) (map[string]int64, error) {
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
	if growth, cached, err := cachedGrowthsTx(ctx, q, at); err != nil || cached {
		return growth[resourceID], err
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

func AttemptStoreBytesTx(ctx context.Context, q dbtx.Queryer, since time.Time) (map[string]map[string]int64, error) {
	out := map[string]map[string]int64{}
	err := dbtx.EachRow(ctx, q, `SELECT k.attempt_id,k.store_id,COALESCE(k.bytes,0)::bigint FROM attempt_scratch k JOIN attempts a ON a.id=k.attempt_id
		WHERE k.state='active' AND (a.exited_at IS NULL OR a.exited_at::timestamptz>$1::timestamptz)
		UNION ALL
		SELECT o.last_attempt_id,o.store_id,COALESCE(o.bytes,0)::bigint FROM run_outputs o JOIN attempts a ON a.id=o.last_attempt_id
		WHERE o.state='active' AND (a.exited_at IS NULL OR a.exited_at::timestamptz>$1::timestamptz)`, []any{since.UTC().Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
		var attemptID, storeID string
		var n int64
		if err := rows.Scan(&attemptID, &storeID, &n); err != nil {
			return err
		}
		if out[attemptID] == nil {
			out[attemptID] = map[string]int64{}
		}
		out[attemptID][storeID] += max(n, 0)
		return nil
	})
	return out, err
}

func ownWritesTx(ctx context.Context, q dbtx.Queryer, since time.Time) (map[string]int64, error) {
	at := since.Format(time.RFC3339Nano)
	type place struct{ node, filesystem string }
	type reserved struct {
		attemptID string
		at        place
		resource  sql.NullString
		quantity  int64
	}
	var leased []reserved
	err := dbtx.EachRow(ctx, q, `SELECT a.id,x.node_id,li.filesystem,li.resource_id,li.quantity
		FROM lease_items li JOIN leases l ON l.id=li.lease_id JOIN executors x ON x.id=l.executor_id JOIN attempts a ON a.id=l.attempt_id
		WHERE li.kind='disk' AND (a.exited_at IS NULL OR a.exited_at::timestamptz>$1::timestamptz)`, []any{at}, func(rows *sql.Rows) error {
		var r reserved
		if err := rows.Scan(&r.attemptID, &r.at.node, &r.at.filesystem, &r.resource, &r.quantity); err != nil {
			return err
		}
		leased = append(leased, r)
		return nil
	})
	if err != nil {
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
		`SELECT store_id,GREATEST((array_agg(engine_bytes ORDER BY sampled_at DESC))[1]-MIN(engine_bytes),0)::bigint FROM store_engine_history WHERE sampled_at>$1::timestamptz GROUP BY store_id`,
	} {
		if err := dbtx.EachRow(ctx, q, query, []any{at}, addStore); err != nil {
			return nil, err
		}
	}
	own := map[string]int64{}
	if err := dbtx.EachRow(ctx, q, `SELECT resource_id,GREATEST((array_agg(v ORDER BY id DESC))[1]-MIN(v),0)::bigint FROM (
		SELECT o.resource_id,o.id,(o.evidence_json::jsonb->>'engine_bytes')::bigint AS v FROM resource_observations o JOIN resource_instances ri ON ri.id=o.resource_id
		WHERE ri.kind='disk' AND o.observed_at::timestamptz>$1::timestamptz AND o.evidence_json::jsonb ? 'engine_bytes') x GROUP BY resource_id`, []any{at}, func(rows *sql.Rows) error {
		var id string
		var n int64
		if err := rows.Scan(&id, &n); err != nil {
			return err
		}
		own[id] += max(n, 0)
		return nil
	}); err != nil {
		return nil, err
	}
	if len(leased) == 0 && len(byStore) == 0 {
		return own, nil
	}
	declared, err := DeclaredStores(ctx, q)
	if err != nil {
		return nil, err
	}
	storePlace := map[string]place{}
	for _, d := range declared {
		storePlace[d.ID] = place{d.Node, d.Filesystem}
	}
	written := map[place]int64{}
	for id, n := range byStore {
		if p, ok := storePlace[id]; ok && n > 0 {
			written[p] += n
		}
	}
	var held map[string]map[string]int64
	if len(leased) > 0 {
		if held, err = AttemptStoreBytesTx(ctx, q, since); err != nil {
			return nil, err
		}
	}
	byResource := map[string]int64{}
	for _, r := range leased {
		var on int64
		for storeID, n := range held[r.attemptID] {
			if storePlace[storeID] == r.at {
				on += n
			}
		}
		if on = min(on, r.quantity); on <= 0 {
			continue
		}
		if r.resource.Valid {
			byResource[r.resource.String] += on
		} else {
			written[r.at] += on
		}
	}
	for id, n := range byResource {
		own[id] += n
	}
	if len(written) == 0 {
		return own, nil
	}
	ids := map[place]string{}
	pools := map[place]string{}
	err = dbtx.EachRow(ctx, q, `SELECT ri.id,ri.node_id,ri.stable_identity,COALESCE(o.evidence_json::jsonb->>'thin_pool','')
		FROM resource_instances ri LEFT JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=ri.id ORDER BY id DESC LIMIT 1)
		WHERE ri.kind='disk'`, nil, func(rows *sql.Rows) error {
		var id, pool string
		var p place
		if err := rows.Scan(&id, &p.node, &p.filesystem, &pool); err != nil {
			return err
		}
		if _, seen := ids[p]; !seen {
			ids[p] = id
			if pool != "" {
				pools[p] = pool
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for p, n := range written {
		if id, ok := ids[p]; ok {
			own[id] += n
		}
		if pool, ok := pools[p]; ok {
			if id, ok := ids[place{p.node, config.ThinPoolPrefix + pool}]; ok {
				own[id] += n
			}
		}
	}
	return own, nil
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
