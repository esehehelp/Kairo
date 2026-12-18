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

const evictRetryAfter = time.Hour

const (
	EvictPlacement = "placement"
	EvictTemporal  = "temporal"
	EvictRaw       = "raw"
)

type EvictionOrder struct {
	ObjectID   string `json:"object_id"`
	Kind       string `json:"kind"`
	ObjectKind string `json:"object_kind,omitempty"`
	SourceID   string `json:"source_id,omitempty"`
	StoreID    string `json:"store_id"`
	Root       string `json:"root"`
	Path       string `json:"path,omitempty"`
	Bytes      int64  `json:"bytes"`
}

type EvictionSettled struct {
	ObjectID   string `json:"object_id"`
	Kind       string `json:"kind"`
	StoreID    string `json:"store_id"`
	ExecutorID string `json:"executor_id"`
	Evicted    bool   `json:"evicted"`
	Reason     string `json:"reason,omitempty"`
}

func evictionFloor(s machine.Store, total int64) int64 {
	if s.ReserveFreeBytes > 0 {
		return max(s.ReserveFreeBytes, MinFetchHeadroom)
	}
	return total / 10
}

func later(a, b string) bool {
	at, err1 := time.Parse(time.RFC3339Nano, a)
	bt, err2 := time.Parse(time.RFC3339Nano, b)
	return err1 == nil && (err2 != nil || at.After(bt))
}

func (s *Store) EvictionsToMake(ctx context.Context, executorID string, rawWanted map[string]int64) ([]EvictionOrder, error) {
	var out []EvictionOrder
	err := dbtx.ReadFirst(ctx, s.db, func(tx *sql.Tx) (err error) {
		out, err = s.evictionsToMakeTx(ctx, tx, executorID, rawWanted)
		return err
	})
	return out, err
}

func (s *Store) evictionsToMakeTx(ctx context.Context, tx *sql.Tx, executorID string, rawWanted map[string]int64) ([]EvictionOrder, error) {
	var err error
	me, err := ExecutorInfoTx(ctx, tx, executorID)
	if err != nil {
		return nil, err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	raws, err := LoadRawNeedsTx(ctx, tx)
	if err != nil {
		return nil, err
	}
	out := []EvictionOrder{}
	for _, d := range declared {
		if d.Class != machine.StoreVolatile || !me.Serves(d, executorID) {
			continue
		}
		claimed, err := evictionsOnStoreTx(ctx, tx, d, executorID, true)
		if err != nil {
			return nil, err
		}
		out = append(out, claimed...)
		dropped, err := dropEvictionsTx(ctx, tx, d, executorID)
		if err != nil {
			return nil, err
		}
		out = append(out, dropped...)
		claimed = append(claimed, dropped...)
		unused, err := unusedCacheEvictionsTx(ctx, tx, d, executorID)
		if err != nil {
			return nil, err
		}
		out = append(out, unused...)
		claimed = append(claimed, unused...)
		var total, free sql.NullInt64
		var observed string
		err = tx.QueryRowContext(ctx, `SELECT total_bytes,free_bytes,observed_at FROM store_observations WHERE store_id=$1 AND usable`, d.ID).Scan(&total, &free, &observed)
		if errors.Is(err, sql.ErrNoRows) || err == nil && (!total.Valid || !free.Valid) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var live sql.NullInt64
		var liveAt string
		err = tx.QueryRowContext(ctx, `SELECT o.free_bytes,o.observed_at FROM resource_instances ri JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=ri.id ORDER BY id DESC LIMIT 1)
			WHERE ri.node_id=$1 AND ri.kind='disk' AND ri.stable_identity=$2 AND o.free_bytes IS NOT NULL AND o.valid_until::timestamptz>now() ORDER BY ri.id LIMIT 1`, d.Node, d.Filesystem).Scan(&live, &liveAt)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if err == nil && live.Valid && later(liveAt, observed) {
			free, observed = live, liveAt
		}
		growth, err := StoreGrowthTx(ctx, tx, d, time.Now())
		if err != nil {
			return nil, err
		}
		fetching, err := fetchesItCanHoldTx(ctx, tx, declared, d, executorID)
		if err != nil {
			return nil, err
		}
		var packing, bringing int64
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(COALESCE(ro.bytes,k.bytes,0)),0)::bigint FROM data_objects o
			LEFT JOIN run_outputs ro ON o.kind='output' AND ro.run_id=o.source_id AND ro.store_id=o.store_id
			LEFT JOIN attempt_scratch k ON o.kind='scratch' AND k.attempt_id=o.source_id
			WHERE o.store_id=$1 AND o.state='packing' AND o.lifecycle='durable'`, d.ID).Scan(&packing); err != nil {
			return nil, err
		}
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(`+bringSQL+`),0)::bigint FROM output_landings l JOIN data_objects d ON d.id=l.object_id
			WHERE l.store_id=$1 AND l.state='bringing'`, d.ID).Scan(&bringing); err != nil {
			return nil, err
		}
		need := evictionFloor(d, total.Int64) + growth + fetching + packing + bringing + min(max(rawWanted[d.ID], raws.ToBring(d.ID), 0), total.Int64) - free.Int64
		for _, o := range claimed {
			need -= o.Bytes
		}
		if need <= 0 {
			continue
		}
		var evicted int64
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM((payload_json::jsonb->>'bytes')::bigint),0)::bigint FROM coordination_events
			WHERE event_type='evicted' AND payload_json::jsonb->>'store_id'=$1 AND created_at::timestamptz>$2::text::timestamptz`, d.ID, observed).Scan(&evicted); err != nil {
			return nil, err
		}
		need -= evicted
		if need <= 0 {
			continue
		}
		rawCandidates, err := evictionCandidatesOnStoreTx(ctx, tx, d, executorID, false)
		if err != nil {
			return nil, err
		}
		orders := make([]EvictionOrder, len(rawCandidates))
		for i, c := range rawCandidates {
			orders[i] = c.order
		}
		reasons, err := evictableReasonsTx(ctx, tx, declared, me.nodeID, d, orders)
		if err != nil {
			return nil, err
		}
		type plannedEviction struct {
			order EvictionOrder
			score *ValueScore
		}
		var plan []plannedEviction
		if s.dataPolicy().EvictionPolicy == EvictionPolicyLRU {
			rem := need
			for i, o := range orders {
				if rem <= 0 {
					break
				}
				if reasons[i] != "" {
					continue
				}
				plan = append(plan, plannedEviction{order: o})
				rem -= o.Bytes
			}
		} else {
			for i := range rawCandidates {
				rawCandidates[i].pin = reasons[i]
			}
			g, err := loadValueGraphTx(ctx, tx, declared, rawCandidates, "", s.dataPolicy().EvictionHalfLife)
			if err != nil {
				return nil, err
			}
			chosen := g.SelectEvictions(d.ID, need)
			plan = make([]plannedEviction, len(chosen))
			for i := range chosen {
				sc := chosen[i]
				plan[i] = plannedEviction{order: sc.Order, score: &sc}
			}
		}
		t := dbtx.Now()
		for _, item := range plan {
			if need <= 0 {
				break
			}
			o := item.order
			var claim sql.Result
			if o.Kind == EvictCache {
				claimedCache, err := claimCacheTx(ctx, tx, o, "short of room")
				if err != nil {
					return nil, err
				}
				if claimedCache {
					need -= o.Bytes
					out = append(out, o)
				}
				continue
			}
			payload := map[string]any{"kind": o.Kind, "store_id": d.ID, "bytes": o.Bytes}
			if item.score != nil {
				payload["policy"] = EvictionPolicyValue
				payload["regen_seconds"] = item.score.RegenSeconds
				payload["delta_seconds"] = item.score.DeltaSeconds
				payload["downstream"] = item.score.DownstreamCount
				if item.score.ValuePerGiB != nil {
					payload["value_per_gib"] = *item.score.ValuePerGiB
				}
			}
			if o.Kind == EvictRaw {
				claim, err = tx.ExecContext(ctx, `UPDATE raw_placements SET state='evicting' WHERE store_id=$1 AND sha256=$2 AND state='ready'`, d.ID, o.ObjectID)
				if err != nil {
					return nil, err
				}
				if n, _ := claim.RowsAffected(); n != 1 {
					continue
				}
				if err = dbtx.AppendEvent(ctx, tx, "eviction_ordered", nil, "raw", o.ObjectID, nil, payload); err != nil {
					return nil, err
				}
				need -= o.Bytes
				out = append(out, o)
				continue
			}
			if o.Kind == EvictPlacement {
				if err := checkTransition(recPlacement, "ready", "evicting"); err != nil {
					return nil, err
				}
				claim, err = tx.ExecContext(ctx, `UPDATE object_placements SET state='evicting',updated_at=$1 WHERE object_id=$2 AND store_id=$3 AND state='ready'`, t, o.ObjectID, d.ID)
			} else {
				if err := checkTransition(recSource, SourcePresent, SourceEvicting); err != nil {
					return nil, err
				}
				claim, err = tx.ExecContext(ctx, `UPDATE data_objects SET source_state='evicting',updated_at=$1 WHERE id=$2 AND source_state='present'`, t, o.ObjectID)
			}
			if err != nil {
				return nil, err
			}
			if n, _ := claim.RowsAffected(); n != 1 {
				continue
			}
			if err = dbtx.AppendEvent(ctx, tx, "eviction_ordered", nil, "object", o.ObjectID, nil, payload); err != nil {
				return nil, err
			}
			need -= o.Bytes
			out = append(out, o)
		}
	}
	return out, nil
}

func evictablesTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, nodeID string, d machine.Store, candidates []EvictionOrder) ([]bool, error) {
	reasons, err := evictableReasonsTx(ctx, q, declared, nodeID, d, candidates)
	if err != nil {
		return nil, err
	}
	out := make([]bool, len(reasons))
	for i, r := range reasons {
		out[i] = r == ""
	}
	return out, nil
}

func evictableReasonsTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, nodeID string, d machine.Store, candidates []EvictionOrder) ([]string, error) {
	out := make([]string, len(candidates))
	if len(candidates) == 0 {
		return out, nil
	}
	pins, err := loadPinsTx(ctx, q)
	if err != nil {
		return nil, err
	}
	owned := make([]string, len(candidates))
	var placements, temporal []string
	for i, o := range candidates {
		switch o.Kind {
		case EvictPlacement:
			placements = append(placements, o.ObjectID)
		case EvictTemporal:
			owned[i] = sourceOwnership(declared, o.ObjectKind, nodeID, d.ID, d.Root, o.Path, o.SourceID)
			if owned[i] == "" {
				temporal = append(temporal, o.ObjectID)
			}
		}
	}
	onNode, err := pins.objectsTx(ctx, q, placements, nodeID)
	if err != nil {
		return nil, err
	}
	anywhere, err := pins.objectsTx(ctx, q, temporal, "")
	if err != nil {
		return nil, err
	}
	nonRepro := map[string]string{}
	if len(temporal) > 0 {
		err = dbtx.EachRow(ctx, q, `SELECT d.id,COALESCE(d.regeneration_problem,
			(SELECT p.regeneration_problem FROM data_objects p WHERE d.producer_task_scope_id IS NOT NULL AND p.producer_task_scope_id=d.producer_task_scope_id AND p.regeneration_problem IS NOT NULL LIMIT 1),
			'') FROM data_objects d WHERE d.id=ANY($1::text[]) AND d.dropped_at IS NULL`, []any{temporal}, func(rows *sql.Rows) error {
			var oid, problem string
			if err := rows.Scan(&oid, &problem); err != nil {
				return err
			}
			if problem != "" {
				nonRepro[oid] = "non-reproducible: " + problem
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	for i, o := range candidates {
		switch o.Kind {
		case EvictCache:
		case EvictRaw:
			out[i] = pins.raw(o.ObjectID, nodeID)
		case EvictPlacement:
			out[i] = onNode[o.ObjectID]
		case EvictTemporal:
			switch {
			case owned[i] != "":
				out[i] = owned[i]
			case anywhere[o.ObjectID] != "":
				out[i] = anywhere[o.ObjectID]
			case nonRepro[o.ObjectID] != "":
				out[i] = nonRepro[o.ObjectID]
			}
		}
	}
	return out, nil
}

func evictionsOnStoreTx(ctx context.Context, tx dbtx.Queryer, d machine.Store, executorID string, claimed bool) ([]EvictionOrder, error) {
	cands, err := evictionCandidatesOnStoreTx(ctx, tx, d, executorID, claimed)
	if err != nil {
		return nil, err
	}
	out := make([]EvictionOrder, len(cands))
	for i, c := range cands {
		out[i] = c.order
	}
	return out, nil
}

func evictionCandidatesOnStoreTx(ctx context.Context, tx dbtx.Queryer, d machine.Store, executorID string, claimed bool) ([]storeCandidate, error) {
	placementState, sourceState := "ready", "present"
	if claimed {
		placementState, sourceState = "evicting", "evicting"
	}
	type candidate struct {
		order    EvictionOrder
		lastUsed sql.NullString
		created  string
	}
	heldSince := time.Now().Add(-evictRetryAfter)
	var placements, temporal []candidate
	err := dbtx.EachRow(ctx, tx, `SELECT p.object_id,COALESCE(p.bytes,0),d.last_used_at,p.created_at FROM object_placements p JOIN data_objects d ON d.id=p.object_id
		WHERE p.store_id=$1 AND p.root=$2 AND p.executor_id=$3 AND p.state=$4`, []any{d.ID, d.Root, executorID, placementState}, func(rows *sql.Rows) error {
		c := candidate{order: EvictionOrder{Kind: EvictPlacement, StoreID: d.ID, Root: d.Root}}
		if err := rows.Scan(&c.order.ObjectID, &c.order.Bytes, &c.lastUsed, &c.created); err != nil {
			return err
		}
		placements = append(placements, c)
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.kind,d.source_id,d.source_path,COALESCE(d.content_bytes,0),d.last_used_at,d.created_at,d.source_reason IS NOT NULL,d.updated_at FROM data_objects d
		WHERE d.store_id=$1 AND d.root=$2 AND d.executor_id=$3 AND d.lifecycle='temporal' AND d.state='packed' AND d.source_state=$4
		AND (d.transfer_state IS NULL OR $5) AND (d.kind<>'import' OR d.delete_source OR d.producer_task_scope_id IS NOT NULL OR $5)`, []any{d.ID, d.Root, executorID, sourceState, claimed}, func(rows *sql.Rows) error {
		c := candidate{order: EvictionOrder{Kind: EvictTemporal, StoreID: d.ID, Root: d.Root}}
		var kept bool
		var updated string
		if err := rows.Scan(&c.order.ObjectID, &c.order.ObjectKind, &c.order.SourceID, &c.order.Path, &c.order.Bytes, &c.lastUsed, &c.created, &kept, &updated); err != nil {
			return err
		}
		if !claimed && kept {
			if at, err := time.Parse(time.RFC3339Nano, updated); err != nil || at.After(heldSince) {
				return nil
			}
		}
		temporal = append(temporal, c)
		return nil
	})
	if err != nil {
		return nil, err
	}
	used := func(c candidate) time.Time {
		at, _ := time.Parse(time.RFC3339Nano, c.created)
		if last, err := time.Parse(time.RFC3339Nano, c.lastUsed.String); c.lastUsed.Valid && err == nil && last.After(at) {
			at = last
		}
		return at
	}
	byUse := func(list []candidate) {
		sort.SliceStable(list, func(i, j int) bool {
			a, b := used(list[i]), used(list[j])
			if !a.Equal(b) {
				return a.Before(b)
			}
			return list[i].order.ObjectID < list[j].order.ObjectID
		})
	}
	var raws []candidate
	rawState := "ready"
	if claimed {
		rawState = "evicting"
	}
	err = dbtx.EachRow(ctx, tx, `SELECT sha256,bytes,last_used_at,created_at,kept_at FROM raw_placements WHERE store_id=$1 AND root=$2 AND executor_id=$3 AND state=$4`,
		[]any{d.ID, d.Root, executorID, rawState}, func(rows *sql.Rows) error {
			c := candidate{order: EvictionOrder{Kind: EvictRaw, StoreID: d.ID, Root: d.Root}}
			var last string
			var kept sql.NullString
			if err := rows.Scan(&c.order.ObjectID, &c.order.Bytes, &last, &c.created, &kept); err != nil {
				return err
			}
			if !claimed && kept.Valid {
				if at, err := time.Parse(time.RFC3339Nano, kept.String); err != nil || at.After(heldSince) {
					return nil
				}
			}
			c.lastUsed = sql.NullString{String: last, Valid: true}
			raws = append(raws, c)
			return nil
		})
	if err != nil {
		return nil, err
	}
	byUse(placements)
	byUse(raws)
	byUse(temporal)
	cacheState := "present"
	if claimed {
		cacheState = "evicting"
	}
	caches, err := cachesOnStoreTx(ctx, tx, d, executorID, cacheState)
	if err != nil {
		return nil, err
	}
	out := make([]storeCandidate, 0, len(placements)+len(raws)+len(caches)+len(temporal))
	for _, c := range append(placements, raws...) {
		out = append(out, storeCandidate{order: c.order, lastUsed: used(c), nodeID: d.Node})
	}
	for _, c := range caches {
		if !claimed && (c.live || keptLately(c.keptAt)) {
			continue
		}
		out = append(out, storeCandidate{order: c.order, lastUsed: c.lastUsed, nodeID: d.Node})
	}
	for _, c := range temporal {
		out = append(out, storeCandidate{order: c.order, lastUsed: used(c), nodeID: d.Node})
	}
	return out, nil
}

func (s *Store) SettleEviction(ctx context.Context, settled EvictionSettled) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	t := dbtx.Now()
	storeID := settled.StoreID
	var nodeID string
	var bytes int64
	switch settled.Kind {
	case EvictCache:
		var done bool
		nodeID, bytes, done, err = settleCacheEvictionTx(ctx, tx, settled, t)
		if err != nil {
			return err
		}
		if done {
			return tx.Commit()
		}
	case EvictRaw:
		var executorID, state string
		err = tx.QueryRowContext(ctx, `SELECT r.executor_id,r.state,r.bytes,x.node_id FROM raw_placements r JOIN executors x ON x.id=r.executor_id
			WHERE r.store_id=$1 AND r.sha256=$2 FOR UPDATE OF r`, settled.StoreID, settled.ObjectID).Scan(&executorID, &state, &bytes, &nodeID)
		if errors.Is(err, sql.ErrNoRows) {
			return tx.Commit()
		}
		if err != nil {
			return err
		}
		if executorID != settled.ExecutorID {
			return fmt.Errorf("raw file %s on %s is executor %s's, not %s's", settled.ObjectID, settled.StoreID, executorID, settled.ExecutorID)
		}
		if state != "evicting" {
			return tx.Commit()
		}
		if settled.Evicted {
			_, err = tx.ExecContext(ctx, `DELETE FROM raw_placements WHERE store_id=$1 AND sha256=$2`, settled.StoreID, settled.ObjectID)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE raw_placements SET state='ready',kept_at=$1 WHERE store_id=$2 AND sha256=$3`, t, settled.StoreID, settled.ObjectID)
		}
	case EvictPlacement:
		var executorID, state string
		err = tx.QueryRowContext(ctx, `SELECT p.executor_id,p.state,COALESCE(p.bytes,0),x.node_id FROM object_placements p JOIN executors x ON x.id=p.executor_id
			WHERE p.object_id=$1 AND p.store_id=$2 FOR UPDATE OF p`, settled.ObjectID, settled.StoreID).Scan(&executorID, &state, &bytes, &nodeID)
		if errors.Is(err, sql.ErrNoRows) {
			return tx.Commit()
		}
		if err != nil {
			return err
		}
		if executorID != settled.ExecutorID {
			return fmt.Errorf("object %s on %s is executor %s's, not %s's", settled.ObjectID, settled.StoreID, executorID, settled.ExecutorID)
		}
		if state != "evicting" {
			return tx.Commit()
		}
		to := "ready"
		if settled.Evicted {
			to = noRecord
		}
		if err = checkTransition(recPlacement, state, to); err != nil {
			return err
		}
		if settled.Evicted {
			_, err = tx.ExecContext(ctx, `DELETE FROM object_placements WHERE object_id=$1 AND store_id=$2`, settled.ObjectID, settled.StoreID)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE object_placements SET state='ready',updated_at=$1 WHERE object_id=$2 AND store_id=$3`, t, settled.ObjectID, settled.StoreID)
		}
	case EvictTemporal:
		var executorID, state, kind, sourceID string
		err = tx.QueryRowContext(ctx, `SELECT d.executor_id,d.source_state,d.kind,d.source_id,d.store_id,COALESCE(d.content_bytes,0),x.node_id FROM data_objects d JOIN executors x ON x.id=d.executor_id
			WHERE d.id=$1 FOR UPDATE OF d`, settled.ObjectID).Scan(&executorID, &state, &kind, &sourceID, &storeID, &bytes, &nodeID)
		if errors.Is(err, sql.ErrNoRows) {
			return dbtx.ErrNotFound
		}
		if err != nil {
			return err
		}
		if executorID != settled.ExecutorID {
			return fmt.Errorf("object %s is executor %s's, not %s's", settled.ObjectID, executorID, settled.ExecutorID)
		}
		if state != "evicting" {
			return tx.Commit()
		}
		to := SourcePresent
		if settled.Evicted {
			to = SourceEvicted
		}
		if err = checkTransition(recSource, state, to); err != nil {
			return err
		}
		if settled.Evicted {
			if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET source_state='evicted',source_reason=NULL,source_deleted_at=$1,updated_at=$2 WHERE id=$3`, t, t, settled.ObjectID); err != nil {
				return err
			}
			if kind == ObjectOutput {
				if err := checkRowsTransitionTx(ctx, tx, recRunOutput, "run_outputs", "run_id=$1 AND store_id=$2", "deleted", sourceID, storeID); err != nil {
					return err
				}
				_, err = tx.ExecContext(ctx, `UPDATE run_outputs SET state='deleted',bytes=0,updated_at=$1 WHERE run_id=$2 AND store_id=$3`, t, sourceID, storeID)
			}
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE data_objects SET source_state='present',source_reason=$1,last_used_at=$2,updated_at=$3 WHERE id=$4`, dbtx.Nullable(settled.Reason), t, t, settled.ObjectID)
		}
	default:
		return fmt.Errorf("an eviction is of a placement, a raw file, a project cache or temporal data, not %q", settled.Kind)
	}
	if err != nil {
		return err
	}
	event := "eviction_kept"
	payload := map[string]any{"kind": settled.Kind, "store_id": storeID, "reason": settled.Reason}
	if settled.Evicted {
		event = "evicted"
		payload["bytes"] = bytes
		if err = requestTrimTx(ctx, tx, nodeID, bytes, t); err != nil {
			return err
		}
	}
	if err = dbtx.AppendEvent(ctx, tx, event, nil, "object", settled.ObjectID, nil, payload); err != nil {
		return err
	}
	return tx.Commit()
}

func noteInputsReadTx(ctx context.Context, tx *sql.Tx, objectIDs []string) error {
	if len(objectIDs) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `UPDATE data_objects SET last_used_at=$1 WHERE id=ANY($2::text[])`, dbtx.Now(), objectIDs)
	return err
}
