package data

import (
	"context"
	"database/sql"
	"sort"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

type DataValuesFilter struct {
	Store        string
	Project      string
	SimulateFree int64
}

type DataValuesResult struct {
	Policy    string       `json:"policy"`
	Objects   []ValueScore `json:"objects"`
	Simulated []ValueScore `json:"simulated,omitempty"`
}

func (s *Store) DataValues(ctx context.Context, filter DataValuesFilter) (DataValuesResult, error) {
	policy := s.dataPolicy().EvictionPolicy
	if policy == "" {
		policy = EvictionPolicyValue
	}
	result := DataValuesResult{Policy: policy, Objects: []ValueScore{}}
	declared, err := DeclaredStores(ctx, s.db)
	if err != nil {
		return result, err
	}
	var targets []machine.Store
	for _, d := range declared {
		if d.Class != machine.StoreVolatile || d.MovedFrom != "" {
			continue
		}
		if filter.Store != "" && d.ID != filter.Store {
			continue
		}
		targets = append(targets, d)
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].ID < targets[j].ID })
	if len(targets) == 0 {
		return result, nil
	}

	pins, err := loadPinsTx(ctx, s.db)
	if err != nil {
		return result, err
	}

	var allCandidates []storeCandidate
	for _, d := range targets {
		cands, err := allStoreCandidatesTx(ctx, s.db, declared, d, pins)
		if err != nil {
			return result, err
		}
		allCandidates = append(allCandidates, cands...)
	}
	if len(allCandidates) == 0 {
		return result, nil
	}

	g, err := loadValueGraphTx(ctx, s.db, declared, allCandidates, filter.Project, s.dataPolicy().EvictionHalfLife)
	if err != nil {
		return result, err
	}
	ranked := g.RankStore(filter.Store)
	if filter.Project != "" {
		filtered := make([]ValueScore, 0, len(ranked))
		for _, r := range ranked {
			if r.Project == filter.Project {
				filtered = append(filtered, r)
			}
		}
		ranked = filtered
	}
	result.Objects = ranked
	if filter.SimulateFree > 0 {
		sim := g.SelectEvictionsAny(filter.Store, filter.SimulateFree)
		if filter.Project != "" {
			filtered := make([]ValueScore, 0, len(sim))
			for _, r := range sim {
				if r.Project == filter.Project {
					filtered = append(filtered, r)
				}
			}
			sim = filtered
		}
		result.Simulated = sim
	}
	return result, nil
}

func allStoreCandidatesTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, d machine.Store, pins *pinIndex) ([]storeCandidate, error) {
	var raw []storeCandidate
	err := dbtx.EachRow(ctx, q, `SELECT p.object_id,COALESCE(p.bytes,0),COALESCE(d.last_used_at,''),p.created_at FROM object_placements p JOIN data_objects d ON d.id=p.object_id
		WHERE p.store_id=$1 AND p.root=$2 AND p.state='ready' ORDER BY p.object_id`, []any{d.ID, d.Root}, func(rows *sql.Rows) error {
		var oid, lastUsed, created string
		var bytes int64
		if err := rows.Scan(&oid, &bytes, &lastUsed, &created); err != nil {
			return err
		}
		lu := parseTimeOrZero(created)
		if t := parseTimeOrZero(lastUsed); t.After(lu) {
			lu = t
		}
		raw = append(raw, storeCandidate{
			order:    EvictionOrder{ObjectID: oid, Kind: EvictPlacement, StoreID: d.ID, Root: d.Root, Bytes: bytes},
			lastUsed: lu,
			nodeID:   d.Node,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, q, `SELECT d.id,d.kind,d.source_id,d.source_path,COALESCE(d.content_bytes,0),COALESCE(d.last_used_at,''),d.created_at FROM data_objects d
		WHERE d.store_id=$1 AND d.root=$2 AND d.lifecycle='temporal' AND d.state='packed' AND d.source_state='present'
		AND d.transfer_state IS NULL AND (d.kind<>'import' OR d.delete_source OR d.producer_task_scope_id IS NOT NULL)
		ORDER BY d.id`, []any{d.ID, d.Root}, func(rows *sql.Rows) error {
		var oid, kind, sourceID, path, lastUsed, created string
		var bytes int64
		if err := rows.Scan(&oid, &kind, &sourceID, &path, &bytes, &lastUsed, &created); err != nil {
			return err
		}
		lu := parseTimeOrZero(created)
		if t := parseTimeOrZero(lastUsed); t.After(lu) {
			lu = t
		}
		raw = append(raw, storeCandidate{
			order:    EvictionOrder{ObjectID: oid, Kind: EvictTemporal, ObjectKind: kind, SourceID: sourceID, StoreID: d.ID, Root: d.Root, Path: path, Bytes: bytes},
			lastUsed: lu,
			nodeID:   d.Node,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, q, `SELECT sha256,bytes,last_used_at,created_at FROM raw_placements WHERE store_id=$1 AND root=$2 AND state='ready' ORDER BY sha256`,
		[]any{d.ID, d.Root}, func(rows *sql.Rows) error {
			var sha, lastUsed, created string
			var bytes int64
			if err := rows.Scan(&sha, &bytes, &lastUsed, &created); err != nil {
				return err
			}
			lu := parseTimeOrZero(created)
			if t := parseTimeOrZero(lastUsed); t.After(lu) {
				lu = t
			}
			raw = append(raw, storeCandidate{
				order:    EvictionOrder{ObjectID: sha, Kind: EvictRaw, StoreID: d.ID, Root: d.Root, Bytes: bytes},
				lastUsed: lu,
				nodeID:   d.Node,
			})
			return nil
		})
	if err != nil {
		return nil, err
	}
	var cacheIdxs []int
	var cacheProjects []string
	err = dbtx.EachRow(ctx, q, `SELECT c.project_scope_id,c.bytes,(c.first_seen_at)::timestamptz,
		EXISTS(SELECT 1 FROM leases l JOIN execution_requests e ON e.id=l.execution_id JOIN executors x ON x.id=l.executor_id
			WHERE e.project_scope_id=c.project_scope_id AND x.node_id=$3 AND l.state IN `+dbtx.LiveLeaseStates+`)
		FROM project_caches c WHERE c.store_id=$1 AND c.root=$2 AND c.state='present' ORDER BY c.project_scope_id`,
		[]any{d.ID, d.Root, d.Node}, func(rows *sql.Rows) error {
			var proj string
			var bytes int64
			var seen time.Time
			var live bool
			if err := rows.Scan(&proj, &bytes, &seen, &live); err != nil {
				return err
			}
			pin := ""
			if live {
				pin = "a live lease on " + d.Node + " uses this project's cache"
			}
			cacheIdxs = append(cacheIdxs, len(raw))
			cacheProjects = append(cacheProjects, proj)
			raw = append(raw, storeCandidate{
				order:    EvictionOrder{ObjectID: proj, Kind: EvictCache, StoreID: d.ID, Root: d.Root, Bytes: bytes},
				lastUsed: seen,
				pin:      pin,
				nodeID:   d.Node,
			})
			return nil
		})
	if err != nil {
		return nil, err
	}
	if len(cacheProjects) > 0 {
		scratchUsed := map[string]time.Time{}
		err = dbtx.EachRow(ctx, q, `SELECT e.project_scope_id,MAX(GREATEST((k.created_at)::timestamptz,(k.updated_at)::timestamptz)) FROM attempt_scratch k
			JOIN attempts a ON a.id=k.attempt_id JOIN execution_requests e ON e.id=a.execution_id
			WHERE k.store_id=$1 AND e.project_scope_id=ANY($2::text[]) GROUP BY e.project_scope_id`,
			[]any{d.ID, cacheProjects}, func(rows *sql.Rows) error {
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
		for _, idx := range cacheIdxs {
			if at, ok := scratchUsed[raw[idx].order.ObjectID]; ok {
				raw[idx].lastUsed = at
			}
		}
	}

	var placements, temporals []string
	for i := range raw {
		switch raw[i].order.Kind {
		case EvictPlacement:
			placements = append(placements, raw[i].order.ObjectID)
		case EvictTemporal:
			if own := sourceOwnership(declared, raw[i].order.ObjectKind, d.Node, d.ID, d.Root, raw[i].order.Path, raw[i].order.SourceID); own != "" {
				raw[i].pin = own
			} else {
				temporals = append(temporals, raw[i].order.ObjectID)
			}
		case EvictRaw:
			if why := pins.raw(raw[i].order.ObjectID, d.Node); why != "" {
				raw[i].pin = why
			}
		}
	}
	onNode, err := pins.objectsTx(ctx, q, placements, d.Node)
	if err != nil {
		return nil, err
	}
	anywhere, err := pins.objectsTx(ctx, q, temporals, "")
	if err != nil {
		return nil, err
	}
	for i := range raw {
		if raw[i].pin != "" {
			continue
		}
		switch raw[i].order.Kind {
		case EvictPlacement:
			raw[i].pin = onNode[raw[i].order.ObjectID]
		case EvictTemporal:
			raw[i].pin = anywhere[raw[i].order.ObjectID]
		}
	}
	return raw, nil
}
