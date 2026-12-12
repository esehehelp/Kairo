package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const EvictCache = "cache"

const cacheUnusedFor = 14 * 24 * time.Hour

func recordCachesObservedTx(ctx context.Context, tx *sql.Tx, obs StoreObservation, t string) error {
	found := make([]string, 0, len(obs.Caches))
	for project, bytes := range obs.Caches {
		if !validCacheID(project) {
			continue
		}
		found = append(found, project)
		if _, err := tx.ExecContext(ctx, `INSERT INTO project_caches(store_id,project_scope_id,root,executor_id,bytes,state,first_seen_at,measured_at)
			VALUES($1,$2,$3,$4,GREATEST($5::bigint,0),'present',$6,$6)
			ON CONFLICT(store_id,project_scope_id) DO UPDATE SET root=excluded.root,executor_id=excluded.executor_id,
			bytes=CASE WHEN $5::bigint>=0 THEN $5::bigint ELSE project_caches.bytes END,
			measured_at=CASE WHEN $5::bigint>=0 THEN excluded.measured_at ELSE project_caches.measured_at END`,
			obs.StoreID, project, obs.Root, obs.ExecutorID, bytes, t); err != nil {
			return err
		}
	}
	if !obs.CachesScanned {
		return nil
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM project_caches WHERE store_id=$1 AND state='present' AND NOT (project_scope_id=ANY($2::text[]))`, obs.StoreID, found)
	return err
}

func validCacheID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

type cacheCandidate struct {
	order    EvictionOrder
	lastUsed time.Time
	live     bool
	keptAt   sql.NullString
}

func cachesOnStoreTx(ctx context.Context, q dbtx.Queryer, d machine.Store, executorID, state string) ([]cacheCandidate, error) {
	var out []cacheCandidate
	err := dbtx.EachRow(ctx, q, `SELECT c.project_scope_id,c.bytes,c.kept_at,(c.first_seen_at)::timestamptz,
		EXISTS(SELECT 1 FROM leases l JOIN execution_requests e ON e.id=l.execution_id JOIN executors x ON x.id=l.executor_id
			WHERE e.project_scope_id=c.project_scope_id AND x.node_id=$5 AND l.state IN `+dbtx.LiveLeaseStates+`)
		FROM project_caches c WHERE c.store_id=$1 AND c.root=$2 AND c.executor_id=$3 AND c.state=$4`,
		[]any{d.ID, d.Root, executorID, state, d.Node}, func(rows *sql.Rows) error {
			c := cacheCandidate{order: EvictionOrder{Kind: EvictCache, StoreID: d.ID, Root: d.Root}}
			if err := rows.Scan(&c.order.ObjectID, &c.order.Bytes, &c.keptAt, &c.lastUsed, &c.live); err != nil {
				return err
			}
			out = append(out, c)
			return nil
		})
	if err != nil || len(out) == 0 {
		return out, err
	}
	projects := make([]string, len(out))
	for i, c := range out {
		projects[i] = c.order.ObjectID
	}
	scratchUsed := map[string]time.Time{}
	err = dbtx.EachRow(ctx, q, `SELECT e.project_scope_id,MAX(GREATEST((k.created_at)::timestamptz,(k.updated_at)::timestamptz)) FROM attempt_scratch k
		JOIN attempts a ON a.id=k.attempt_id JOIN execution_requests e ON e.id=a.execution_id
		WHERE k.store_id=$1 AND e.project_scope_id=ANY($2::text[]) GROUP BY e.project_scope_id`,
		[]any{d.ID, projects}, func(rows *sql.Rows) error {
			var project string
			var at time.Time
			if err := rows.Scan(&project, &at); err != nil {
				return err
			}
			scratchUsed[project] = at
			return nil
		})
	if err != nil {
		return nil, err
	}
	for i := range out {
		if at, ok := scratchUsed[out[i].order.ObjectID]; ok {
			out[i].lastUsed = at
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].lastUsed.Equal(out[j].lastUsed) {
			return out[i].lastUsed.Before(out[j].lastUsed)
		}
		return out[i].order.ObjectID < out[j].order.ObjectID
	})
	return out, err
}

func claimCacheTx(ctx context.Context, tx *sql.Tx, o EvictionOrder, why string) (bool, error) {
	claim, err := tx.ExecContext(ctx, `UPDATE project_caches SET state='evicting' WHERE store_id=$1 AND project_scope_id=$2 AND state='present'`, o.StoreID, o.ObjectID)
	if err != nil {
		return false, err
	}
	if n, _ := claim.RowsAffected(); n != 1 {
		return false, nil
	}
	return true, dbtx.AppendEvent(ctx, tx, "eviction_ordered", nil, "cache", o.ObjectID, nil, map[string]any{"kind": o.Kind, "store_id": o.StoreID, "bytes": o.Bytes, "why": why})
}

func unusedCacheEvictionsTx(ctx context.Context, tx *sql.Tx, d machine.Store, executorID string) ([]EvictionOrder, error) {
	caches, err := cachesOnStoreTx(ctx, tx, d, executorID, "present")
	if err != nil {
		return nil, err
	}
	var out []EvictionOrder
	before := time.Now().Add(-cacheUnusedFor)
	for _, c := range caches {
		if c.live || !c.lastUsed.Before(before) || keptLately(c.keptAt) {
			continue
		}
		claimed, err := claimCacheTx(ctx, tx, c.order, "unused since "+c.lastUsed.UTC().Format(time.RFC3339))
		if err != nil {
			return nil, err
		}
		if claimed {
			out = append(out, c.order)
		}
	}
	return out, nil
}

func keptLately(keptAt sql.NullString) bool {
	if !keptAt.Valid {
		return false
	}
	at, err := time.Parse(time.RFC3339Nano, keptAt.String)
	return err != nil || at.After(time.Now().Add(-evictRetryAfter))
}

func settleCacheEvictionTx(ctx context.Context, tx *sql.Tx, settled EvictionSettled, t string) (nodeID string, bytes int64, done bool, err error) {
	var executorID, state string
	err = tx.QueryRowContext(ctx, `SELECT c.executor_id,c.state,c.bytes,x.node_id FROM project_caches c JOIN executors x ON x.id=c.executor_id
		WHERE c.store_id=$1 AND c.project_scope_id=$2 FOR UPDATE OF c`, settled.StoreID, settled.ObjectID).Scan(&executorID, &state, &bytes, &nodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, true, nil
	}
	if err != nil {
		return "", 0, false, err
	}
	if executorID != settled.ExecutorID {
		return "", 0, false, fmt.Errorf("cache %s on %s is executor %s's, not %s's", settled.ObjectID, settled.StoreID, executorID, settled.ExecutorID)
	}
	if state != "evicting" {
		return "", 0, true, nil
	}
	if settled.Evicted {
		_, err = tx.ExecContext(ctx, `DELETE FROM project_caches WHERE store_id=$1 AND project_scope_id=$2`, settled.StoreID, settled.ObjectID)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE project_caches SET state='present',kept_at=$1 WHERE store_id=$2 AND project_scope_id=$3`, t, settled.StoreID, settled.ObjectID)
	}
	return nodeID, bytes, false, err
}
