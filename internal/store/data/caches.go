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

// Project caches (issue #54 (c); the owner's decision of 2026-11-30): a
// project's cache directory on a volatile store, <root>/cache/<project scope
// id> (executor/confine.go: what its attempts keep for one another, such as
// a venv or compiled kernels), is Kairo's to remove, but only while no lease
// of the project is live on the store's node:
//   - when the store is short of room (evictions.go), the least recently
//     used first, after what was brought there and the raw files (each had
//     again by a copy) and before temporal data (made again only by its
//     task);
//   - whatever the room, one unused for cacheUnusedFor.
//
// Its executor reports each cache's bytes with the store (StoreObservation
// Caches; project_caches). A cache was last used when an attempt of its
// project last had its scratch on the store (the cache is made on the store
// the scratch is: attempt_scratch's times), or, with no such attempt, when
// it was first found (a cache from before the reports began is as old as
// its project's last attempt there, not as new as the first report).

// EvictCache: a project's cache directory (ObjectID its project scope id).
const EvictCache = "cache"

// cacheUnusedFor is how long a cache goes unused before it is removed
// whatever the room.
const cacheUnusedFor = 14 * 24 * time.Hour

// recordCachesObservedTx keeps what a report found of the store's project
// caches: each one's bytes (-1: found, not measured this time) and, after a
// whole scan, forgets those not found.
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

// validCacheID: a project scope id as a cache directory is named.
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

// cacheCandidate is a project cache on a store as eviction sees it.
type cacheCandidate struct {
	order    EvictionOrder
	lastUsed time.Time
	live     bool
	keptAt   sql.NullString
}

// cachesOnStoreTx are the project caches on store d that executor serves, in
// state, the least recently used first.
func cachesOnStoreTx(ctx context.Context, q dbtx.Queryer, d machine.Store, executorID, state string) ([]cacheCandidate, error) {
	var out []cacheCandidate
	err := dbtx.EachRow(ctx, q, `SELECT c.project_scope_id,c.bytes,c.kept_at,
		COALESCE((SELECT MAX(GREATEST((k.created_at)::timestamptz,(k.updated_at)::timestamptz)) FROM attempt_scratch k
			JOIN attempts a ON a.id=k.attempt_id JOIN execution_requests e ON e.id=a.execution_id
			WHERE k.store_id=c.store_id AND e.project_scope_id=c.project_scope_id),(c.first_seen_at)::timestamptz),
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
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].lastUsed.Equal(out[j].lastUsed) {
			return out[i].lastUsed.Before(out[j].lastUsed)
		}
		return out[i].order.ObjectID < out[j].order.ObjectID
	})
	return out, err
}

// claimCacheTx claims a cache for eviction (evicting), with its event: false
// when it is no longer there to claim.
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

// unusedCacheEvictionsTx claims, on store d, the caches unused for
// cacheUnusedFor whose project has no live lease on the node: they go
// whatever the room.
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

// keptLately: kept instead of evicted within evictRetryAfter.
func keptLately(keptAt sql.NullString) bool {
	if !keptAt.Valid {
		return false
	}
	at, err := time.Parse(time.RFC3339Nano, keptAt.String)
	return err != nil || at.After(time.Now().Add(-evictRetryAfter))
}

// settleCacheEvictionTx settles an executor's eviction of a cache: evicted,
// it is forgotten (made again by the project's next attempt there); kept, it
// is present again and not ordered again for evictRetryAfter. done: nothing
// more to record (forgotten already, or not being evicted).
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
