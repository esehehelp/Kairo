package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

type StoreRoom struct {
	StoreID   string `json:"store_id"`
	Free      int64  `json:"free"`
	Evictable int64  `json:"evictable"`
	Known     bool   `json:"known"`
}

func (r StoreRoom) Holds(bytes int64) bool { return !r.Known || r.Free+r.Evictable >= bytes }

func (r StoreRoom) roomy(than StoreRoom) bool {
	switch {
	case !r.Known || !than.Known:
		return !r.Known && than.Known
	default:
		return r.Free+r.Evictable > than.Free+than.Evictable
	}
}

func (r StoreRoom) String() string {
	if !r.Known {
		return "store " + r.StoreID + ": room not observed"
	}
	return fmt.Sprintf("store %s: %d bytes free after what it leaves free and its other fetches, %d it could evict", r.StoreID, r.Free, r.Evictable)
}

func bringBytes(content, pack sql.NullInt64) int64 {
	if content.Valid && content.Int64 > 0 {
		return content.Int64
	}
	return pack.Int64
}

const bringSQL = `COALESCE(NULLIF(d.content_bytes,0),d.pack_bytes,0)`

func FetchNeedTx(ctx context.Context, q dbtx.Queryer, objectID string) (int64, error) {
	var content, pack sql.NullInt64
	if err := q.QueryRowContext(ctx, `SELECT content_bytes,pack_bytes FROM data_objects WHERE id=$1`, objectID).Scan(&content, &pack); err != nil {
		return 0, err
	}
	need := bringBytes(content, pack)
	chain, listed, err := snapshotChainTx(ctx, q, objectID)
	if err != nil || !listed {
		return need, err
	}
	for _, p := range chain {
		need += bringBytes(sql.NullInt64{Int64: p.ContentBytes, Valid: true}, sql.NullInt64{Int64: p.PackBytes, Valid: true})
	}
	return need, nil
}

func storeRoomTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, d machine.Store, executorID, objectID string) (StoreRoom, error) {
	room, err := fetchRoomTx(ctx, q, []machine.Store{d}, objectID)
	if err != nil {
		return StoreRoom{}, err
	}
	r := StoreRoom{StoreID: d.ID, Free: room[d.ID]}
	if r.Free == unknownRoom {
		r.Free = 0
		return r, nil
	}
	r.Known = true
	raws, err := LoadRawNeedsTx(ctx, q)
	if err != nil {
		return r, err
	}
	r.Free -= raws.ToBring(d.ID)
	r.Evictable, err = storeEvictableTx(ctx, q, declared, d, executorID, objectID)
	return r, err
}

type passMemoKey struct{}

type evictableSet struct {
	candidates []EvictionOrder
	evictable  []bool
}

type passMemo struct {
	mu        sync.Mutex
	evictable map[[3]string]evictableSet
}

func WithPassMemo(ctx context.Context) context.Context {
	return context.WithValue(ctx, passMemoKey{}, &passMemo{evictable: map[[3]string]evictableSet{}})
}

func storeEvictableTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, d machine.Store, executorID, objectID string) (int64, error) {
	set, err := storeEvictablesTx(ctx, q, declared, d, executorID)
	if err != nil {
		return 0, err
	}
	var total int64
	for i, o := range set.candidates {
		if set.evictable[i] && o.ObjectID != objectID {
			total += o.Bytes
		}
	}
	return total, nil
}

func storeEvictablesTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, d machine.Store, executorID string) (evictableSet, error) {
	memo, _ := ctx.Value(passMemoKey{}).(*passMemo)
	key := [3]string{d.ID, d.Root, executorID}
	if memo != nil {
		memo.mu.Lock()
		set, ok := memo.evictable[key]
		memo.mu.Unlock()
		if ok {
			return set, nil
		}
	}
	var nodeID string
	if err := q.QueryRowContext(ctx, `SELECT node_id FROM executors WHERE id=$1`, executorID).Scan(&nodeID); err != nil {
		return evictableSet{}, err
	}
	candidates, err := evictionsOnStoreTx(ctx, q, d, executorID, false)
	if err != nil {
		return evictableSet{}, err
	}
	evictable, err := evictablesTx(ctx, q, declared, nodeID, d, candidates)
	if err != nil {
		return evictableSet{}, err
	}
	set := evictableSet{candidates: candidates, evictable: evictable}
	if memo != nil {
		memo.mu.Lock()
		memo.evictable[key] = set
		memo.mu.Unlock()
	}
	return set, nil
}

func EvictableTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, stores []string) (map[string]int64, error) {
	out := map[string]int64{}
	byNode := map[string][]placementStore{}
	for _, d := range declared {
		if !slices.Contains(stores, d.ID) || d.Class != machine.StoreVolatile {
			continue
		}
		if _, ok := byNode[d.Node]; !ok {
			served, err := placementStoresTx(ctx, q, declared, d.Node)
			if err != nil {
				return nil, err
			}
			byNode[d.Node] = served
		}
		for _, s := range byNode[d.Node] {
			if s.store.ID == d.ID {
				n, err := storeEvictableTx(ctx, q, declared, s.store, s.executor, "")
				if err != nil {
					return nil, err
				}
				out[d.ID] = n
			}
		}
	}
	return out, nil
}

func NodeRoomTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, nodeID string) (StoreRoom, bool, error) {
	stores, err := placementStoresTx(ctx, q, declared, nodeID)
	if err != nil || len(stores) == 0 {
		return StoreRoom{}, false, err
	}
	var best StoreRoom
	for i, s := range stores {
		r, err := storeRoomTx(ctx, q, declared, s.store, s.executor, "")
		if err != nil {
			return StoreRoom{}, false, err
		}
		if i == 0 || r.roomy(best) {
			best = r
		}
	}
	return best, true, nil
}

func fetchStoreTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, nodeID, objectID string) (machine.Store, string, StoreRoom, bool, error) {
	stores, err := placementStoresTx(ctx, q, declared, nodeID)
	if err != nil || len(stores) == 0 {
		return machine.Store{}, "", StoreRoom{}, false, err
	}
	need, err := FetchNeedTx(ctx, q, objectID)
	if err != nil {
		return machine.Store{}, "", StoreRoom{}, false, err
	}
	pick, fits := -1, false
	var room StoreRoom
	for i, s := range stores {
		r, err := storeRoomTx(ctx, q, declared, s.store, s.executor, objectID)
		if err != nil {
			return machine.Store{}, "", StoreRoom{}, false, err
		}
		holds := r.Holds(need)
		if pick < 0 || holds && !fits || holds == fits && r.roomy(room) {
			pick, fits, room = i, holds, r
		}
	}
	return stores[pick].store, stores[pick].executor, room, fits, nil
}

func fetchesItCanHoldTx(ctx context.Context, tx *sql.Tx, declared []machine.Store, d machine.Store, executorID string) (int64, error) {
	var needs []int64
	var heads []string
	err := dbtx.EachRow(ctx, tx, `SELECT `+bringSQL+`,d.id,d.kind='run-snapshot' AND d.present_listed FROM object_placements p JOIN data_objects d ON d.id=p.object_id
		WHERE p.store_id=$1 AND p.root=$2 AND p.state='fetching'`, []any{d.ID, d.Root}, func(rows *sql.Rows) error {
		var n int64
		var id string
		var head bool
		if err := rows.Scan(&n, &id, &head); err != nil {
			return err
		}
		if head {
			heads = append(heads, id)
			return nil
		}
		needs = append(needs, n)
		return nil
	})
	if err != nil {
		return 0, err
	}
	for _, id := range heads {
		n, err := FetchNeedTx(ctx, tx, id)
		if err != nil {
			return 0, err
		}
		needs = append(needs, n)
	}
	if len(needs) == 0 {
		return 0, nil
	}
	room, err := storeRoomTx(ctx, tx, declared, d, executorID, "")
	if err != nil {
		return 0, err
	}
	var total, avail int64
	for _, n := range needs {
		avail += n
	}
	if !room.Known {
		return avail, nil
	}
	avail += room.Free + room.Evictable
	slices.Sort(needs)
	for _, n := range needs {
		if n <= avail {
			total += n
			avail -= n
		}
	}
	return total, nil
}

type FetchRefused struct {
	ObjectID   string `json:"object_id"`
	StoreID    string `json:"store_id"`
	ExecutorID string `json:"executor_id"`
	FreeBytes  int64  `json:"free_bytes"`
	NeedBytes  int64  `json:"need_bytes"`
	LeaveBytes int64  `json:"leave_bytes"`
}

func (s *Store) RefuseFetch(ctx context.Context, refused FetchRefused) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	var d *machine.Store
	for i := range declared {
		if declared[i].ID == refused.StoreID {
			d = &declared[i]
		}
	}
	if d == nil {
		return fmt.Errorf("%w: store %s", dbtx.ErrNotFound, refused.StoreID)
	}
	var projectID sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT d.project_scope_id FROM object_placements p JOIN data_objects d ON d.id=p.object_id
		WHERE p.object_id=$1 AND p.store_id=$2 AND p.executor_id=$3 AND p.state='fetching' FOR UPDATE OF p`, refused.ObjectID, refused.StoreID, refused.ExecutorID).Scan(&projectID)
	if errors.Is(err, sql.ErrNoRows) {
		problem := fmt.Sprintf("no room on %s: %d bytes free, %d to bring, %d to leave free", refused.StoreID, refused.FreeBytes, refused.NeedBytes, refused.LeaveBytes)
		if _, err = tx.ExecContext(ctx, `UPDATE output_landings SET problem=$4,problem_at=COALESCE(problem_at,$5) WHERE object_id=$1 AND store_id=$2 AND executor_id=$3 AND state='bringing'`,
			refused.ObjectID, refused.StoreID, refused.ExecutorID, problem, dbtx.Now()); err != nil {
			return err
		}
		return tx.Commit()
	}
	if err != nil {
		return err
	}
	need, err := FetchNeedTx(ctx, tx, refused.ObjectID)
	if err != nil {
		return err
	}
	room, err := storeRoomTx(ctx, tx, declared, *d, refused.ExecutorID, refused.ObjectID)
	if err != nil {
		return err
	}
	if room.Holds(need) {
		if _, err = tx.ExecContext(ctx, `UPDATE object_placements SET refused_at=$4 WHERE object_id=$1 AND store_id=$2 AND executor_id=$3 AND state='fetching'`,
			refused.ObjectID, refused.StoreID, refused.ExecutorID, dbtx.Now()); err != nil {
			return err
		}
		return tx.Commit()
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM object_placements WHERE object_id=$1 AND store_id=$2 AND executor_id=$3 AND state='fetching'`, refused.ObjectID, refused.StoreID, refused.ExecutorID); err != nil {
		return err
	}
	var project *string
	if projectID.Valid {
		project = &projectID.String
	}
	if err = dbtx.AppendEvent(ctx, tx, "fetch_dropped", project, "object", refused.ObjectID, nil, map[string]any{
		"store_id": refused.StoreID, "executor_id": refused.ExecutorID, "bytes": need, "free": room.Free, "evictable": room.Evictable,
		"observed_free": refused.FreeBytes, "leave_free": refused.LeaveBytes,
		"reason": fmt.Sprintf("the store cannot hold it: %d bytes to bring; %s", need, room)}); err != nil {
		return err
	}
	return tx.Commit()
}

const RefusalMemory = time.Hour

func FetchRefusalsTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, since time.Time) (map[string]map[string]string, error) {
	nodeOf := map[string]string{}
	for _, d := range declared {
		nodeOf[d.ID] = d.Node
	}
	out := map[string]map[string]string{}
	err := dbtx.EachRow(ctx, q, `SELECT aggregate_id,COALESCE(payload_json::jsonb->>'store_id',''),COALESCE(payload_json::jsonb->>'reason',''),created_at FROM coordination_events
		WHERE event_type='fetch_dropped' AND created_at>=$2 AND payload_json::jsonb->>'reason' LIKE 'the store cannot hold it%' AND created_at::timestamptz>$1::timestamptz ORDER BY sequence`,
		[]any{since.UTC().Format(time.RFC3339Nano), since.UTC().Format("2006-01-02T15:04:05")}, func(rows *sql.Rows) error {
			var objectID, storeID, reason, at string
			if err := rows.Scan(&objectID, &storeID, &reason, &at); err != nil {
				return err
			}
			node := nodeOf[storeID]
			if node == "" {
				return nil
			}
			if out[objectID] == nil {
				out[objectID] = map[string]string{}
			}
			out[objectID][node] = fmt.Sprintf("a fetch of it to %s was refused at %s: %s", storeID, at, reason)
			return nil
		})
	return out, err
}
