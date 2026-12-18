package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

type FetchOrder struct {
	ObjectID       string      `json:"object_id"`
	StoreID        string      `json:"store_id"`
	Root           string      `json:"root"`
	PackBytes      int64       `json:"pack_bytes"`
	ContentBytes   int64       `json:"content_bytes"`
	PackSHA256     string      `json:"pack_sha256"`
	ManifestSHA256 string      `json:"manifest_sha256"`
	Source         CopySource  `json:"source"`
	RunID          string      `json:"run_id,omitempty"`
	LeaveFree      int64       `json:"leave_free,omitempty"`
	Empty          bool        `json:"empty,omitempty"`
	Chain          []FetchPart `json:"chain,omitempty"`
	PresentListed  bool        `json:"present_listed,omitempty"`
}

type FetchPart struct {
	ObjectID       string     `json:"object_id"`
	PackBytes      int64      `json:"pack_bytes"`
	ContentBytes   int64      `json:"content_bytes"`
	PackSHA256     string     `json:"pack_sha256"`
	ManifestSHA256 string     `json:"manifest_sha256"`
	Source         CopySource `json:"source"`
}

type fetchSource struct {
	src  CopySource
	node string
	live bool
	goes bool
}

func fetchSourcesTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID string, byID map[string]machine.Store, objectID, packStore, packRoot, sourceState string) ([]fetchSource, []fetchSource, error) {
	var local, remote []fetchSource
	type copyRow struct{ storeID, root, month, copier string }
	var copyRows []copyRow
	err := dbtx.EachRow(ctx, tx, `SELECT c.store_id,c.root,c.month,c.executor_id FROM object_copies c WHERE c.object_id=$1 AND c.state='verified' AND c.check_problem IS NULL ORDER BY c.store_id`,
		[]any{objectID}, func(r *sql.Rows) error {
			var c copyRow
			if err := r.Scan(&c.storeID, &c.root, &c.month, &c.copier); err != nil {
				return err
			}
			copyRows = append(copyRows, c)
			return nil
		})
	if err != nil {
		return nil, nil, err
	}
	for _, c := range copyRows {
		d, ok := byID[c.storeID]
		if !ok || d.Class != machine.StoreDurable || d.Root != c.root {
			continue
		}
		if me.Serves(d, executorID) {
			local = append(local, fetchSource{src: CopySource{Local: true, StoreID: c.storeID, Root: c.root, Month: c.month}})
			continue
		}
		info, found, err := storeServerTx(ctx, tx, d)
		if err != nil {
			return nil, nil, err
		}
		if found {
			remote = append(remote, fetchSource{src: CopySource{StoreID: c.storeID, Root: c.root, Month: c.month, Addr: info.attrs["pack_addr"]}, node: info.nodeID})
		}
	}
	if d, ok := byID[packStore]; ok && d.Root == packRoot && (sourceState == "present" || sourceState == SourceDeleting) {
		if me.Serves(d, executorID) {
			local = append(local, fetchSource{src: CopySource{Local: true, StoreID: packStore, Root: packRoot}})
		} else if info, found, err := storeServerTx(ctx, tx, d); err != nil {
			return nil, nil, err
		} else if found {
			remote = append(remote, fetchSource{src: CopySource{StoreID: packStore, Root: packRoot, Addr: info.attrs["pack_addr"]}, node: info.nodeID, live: info.live(time.Now().UTC())})
		}
	}
	if len(remote) > 1 {
		goes, err := GoingNodesTx(ctx, tx)
		if err != nil {
			return nil, nil, err
		}
		for i := range remote {
			remote[i].goes = goes[remote[i].node]
		}
	}
	return local, remote, nil
}

func chooseRemote(remote []fetchSource) fetchSource {
	best, rank := remote[0], 4
	for _, r := range remote {
		k := 3
		switch {
		case r.src.Addr == "":
		case r.live && !r.goes:
			k = 0
		case r.live:
			k = 1
		default:
			k = 2
		}
		if k < rank {
			best, rank = r, k
		}
	}
	return best
}

type partToken func(partID, hash string, src CopySource, node string) error

func placementPartToken(ctx context.Context, tx *sql.Tx, headID, storeID, expires string) partToken {
	return func(partID, hash string, src CopySource, node string) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO placement_parts(object_id,store_id,part_id,token_hash,token_expires_at,source_store_id,source_root,source_month,source_node_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
			ON CONFLICT(object_id,store_id,part_id) DO UPDATE SET token_hash=excluded.token_hash,token_expires_at=excluded.token_expires_at,source_store_id=excluded.source_store_id,
			source_root=excluded.source_root,source_month=excluded.source_month,source_node_id=excluded.source_node_id`,
			headID, storeID, partID, hash, expires, src.StoreID, src.Root, dbtx.Nullable(src.Month), node)
		return err
	}
}

func chainPartsTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID string, byID map[string]machine.Store, headID string, record partToken) ([]FetchPart, bool, error) {
	chain, listed, err := snapshotChainTx(ctx, tx, headID)
	if err != nil || !listed || len(chain) == 0 {
		return nil, err == nil, err
	}
	parts := make([]FetchPart, 0, len(chain))
	for _, p := range chain {
		part := FetchPart{ObjectID: p.ObjectID, PackBytes: p.PackBytes, ContentBytes: p.ContentBytes}
		var packStore, packRoot, sourceState string
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(pack_sha256,''),COALESCE(manifest_sha256,''),store_id,root,source_state FROM data_objects WHERE id=$1`, p.ObjectID).
			Scan(&part.PackSHA256, &part.ManifestSHA256, &packStore, &packRoot, &sourceState); err != nil {
			return nil, false, err
		}
		local, remote, err := fetchSourcesTx(ctx, tx, me, executorID, byID, p.ObjectID, packStore, packRoot, sourceState)
		if err != nil {
			return nil, false, err
		}
		switch {
		case len(local) > 0:
			part.Source = local[0].src
		case len(remote) > 0:
			chosen := chooseRemote(remote)
			part.Source = chosen.src
			if part.Source.Addr != "" {
				token, hash, err := dbtx.NewSecret("kairo_fetch_")
				if err != nil {
					return nil, false, err
				}
				if err = record(p.ObjectID, hash, part.Source, chosen.node); err != nil {
					return nil, false, err
				}
				part.Source.Token = token
			}
		default:
			return nil, false, nil
		}
		parts = append(parts, part)
	}
	return parts, true, nil
}

type FetchMade struct {
	ObjectID   string `json:"object_id"`
	StoreID    string `json:"store_id"`
	ExecutorID string `json:"executor_id"`
	Path       string `json:"path"`
	Bytes      int64  `json:"bytes"`
	RunID      string `json:"run_id,omitempty"`
}

const fetchTokenLife = 12 * time.Hour

func inputDirOf(root, objectID string) string {
	sep := "/"
	if !strings.HasPrefix(root, "/") && strings.Contains(root, `\`) {
		sep = `\`
	}
	return strings.TrimRight(root, `/\`) + sep + "inputs" + sep + objectID
}

func fetchRoomTx(ctx context.Context, q dbtx.Queryer, stores []machine.Store, objectID string) (map[string]int64, error) {
	room := map[string]int64{}
	for _, s := range stores {
		var free sql.NullInt64
		var usable bool
		var observed string
		err := q.QueryRowContext(ctx, `SELECT free_bytes,usable,observed_at FROM store_observations WHERE store_id=$1`, s.ID).Scan(&free, &usable, &observed)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			room[s.ID] = unknownRoom
			continue
		case err != nil:
			return nil, err
		case !usable:
			room[s.ID] = 0
			continue
		case !free.Valid:
			room[s.ID] = unknownRoom
			continue
		}
		fetching, err := fetchingBytesTx(ctx, q, s, objectID, observed)
		if err != nil {
			return nil, err
		}
		leave, err := LeaveFreeTx(ctx, q, s, time.Now())
		if err != nil {
			return nil, err
		}
		room[s.ID] = free.Int64 - leave - fetching
	}
	return room, nil
}

func fetchingBytesTx(ctx context.Context, q dbtx.Queryer, s machine.Store, except, observed string) (int64, error) {
	var total int64
	var heads []string
	err := dbtx.EachRow(ctx, q, `SELECT CASE WHEN p.state='ready' THEN COALESCE(NULLIF(p.bytes,0),`+bringSQL+`) ELSE `+bringSQL+` END,d.id,p.state='fetching' AND d.kind='run-snapshot' AND d.present_listed
		FROM object_placements p JOIN data_objects d ON d.id=p.object_id
		WHERE (p.store_id=$1 OR $3<>'' AND p.store_id IN(SELECT m.id FROM machine_stores m WHERE m.node_id=$4 AND m.declaration_json::jsonb->>'filesystem'=$3)) AND p.object_id<>$2
		AND (p.state='fetching' OR p.state='ready' AND p.ready_at::timestamptz>$5::timestamptz)`, []any{s.ID, except, s.Filesystem, s.Node, observed}, func(rows *sql.Rows) error {
		var n int64
		var id string
		var head bool
		if err := rows.Scan(&n, &id, &head); err != nil {
			return err
		}
		if head {
			heads = append(heads, id)
		} else {
			total += n
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	for _, id := range heads {
		n, err := FetchNeedTx(ctx, q, id)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

const FetchMoveAfter = time.Hour

const MinFetchHeadroom = 1 << 30

func placementStoreTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, nodeID string) (machine.Store, string, bool, error) {
	stores, err := placementStoresTx(ctx, q, declared, nodeID)
	if err != nil || len(stores) == 0 {
		return machine.Store{}, "", false, err
	}
	return stores[0].store, stores[0].executor, true, nil
}

func placementStoreWithRoomTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, nodeID, objectID string, need int64) (machine.Store, string, bool, error) {
	stores, err := placementStoresTx(ctx, q, declared, nodeID)
	if err != nil || len(stores) == 0 {
		return machine.Store{}, "", false, err
	}
	all := make([]machine.Store, len(stores))
	for i, s := range stores {
		all[i] = s.store
	}
	room, err := fetchRoomTx(ctx, q, all, objectID)
	if err != nil {
		return machine.Store{}, "", false, err
	}
	var best *placementStore
	for i, s := range stores {
		if room[s.store.ID] < max(need, 1) {
			continue
		}
		if best == nil || room[s.store.ID] > room[best.store.ID] {
			best = &stores[i]
		}
	}
	if best == nil {
		return machine.Store{}, "", false, nil
	}
	return best.store, best.executor, true, nil
}

type placementStore struct {
	store    machine.Store
	executor string
}

func placementStoresTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, nodeID string) ([]placementStore, error) {
	executors, err := nodeExecutorsTx(ctx, q, nodeID, false)
	if err != nil {
		return nil, err
	}
	var attrs string
	if err := q.QueryRowContext(ctx, `SELECT attributes_json FROM nodes WHERE id=$1`, nodeID).Scan(&attrs); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	nodeAttrs := map[string]string{}
	_ = json.Unmarshal([]byte(attrs), &nodeAttrs)
	unowned := machine.UnownedFilesystems(nodeAttrs)
	stores := make([]machine.Store, 0, len(declared))
	for _, d := range declared {
		if d.Node == nodeID && d.Class == machine.StoreVolatile && d.MovedFrom == "" && !unowned[strings.ToUpper(strings.TrimRight(d.Filesystem, `\/`))] {
			stores = append(stores, d)
		}
	}
	sort.Slice(stores, func(i, j int) bool { return stores[i].ID < stores[j].ID })
	var out []placementStore
	for _, d := range stores {
		for _, info := range executors {
			if info.Serves(d, info.id) {
				out = append(out, placementStore{d, info.id})
				break
			}
		}
	}
	return out, nil
}

func moveWaitingFetchesTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID string, declared []machine.Store, byID map[string]machine.Store) error {
	type waiting struct {
		objectID, storeID, root, projectID string
		bytes                              int64
	}
	var fetches []waiting
	err := dbtx.EachRow(ctx, tx, `SELECT p.object_id,p.store_id,p.root,p.created_at::timestamptz<$2::text::timestamptz,COALESCE(d.project_scope_id,''),`+bringSQL+` FROM object_placements p JOIN data_objects d ON d.id=p.object_id
		WHERE p.executor_id=$1 AND p.state='fetching' ORDER BY p.created_at,p.object_id`, []any{executorID, time.Now().UTC().Add(-FetchMoveAfter).Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
		var w waiting
		var old bool
		if err := rows.Scan(&w.objectID, &w.storeID, &w.root, &old, &w.projectID, &w.bytes); err != nil {
			return err
		}
		if d, ok := byID[w.storeID]; old || ok && (d.MovedFrom != "" || d.Root != w.root) {
			fetches = append(fetches, w)
		}
		return nil
	})
	if err != nil || len(fetches) == 0 {
		return err
	}
	for i := range fetches {
		if fetches[i].bytes, err = FetchNeedTx(ctx, tx, fetches[i].objectID); err != nil {
			return err
		}
	}
	stores, err := placementStoresTx(ctx, tx, declared, me.nodeID)
	if err != nil {
		return err
	}
	var mine []machine.Store
	for _, s := range stores {
		if s.executor == executorID {
			mine = append(mine, s.store)
		}
	}
	raws, err := LoadRawNeedsTx(ctx, tx)
	if err != nil {
		return err
	}
	rebase := func(w waiting, d machine.Store) error {
		if w.root == d.Root {
			return nil
		}
		result, err := tx.ExecContext(ctx, `UPDATE object_placements SET root=$1,path=$2,token_hash=NULL,token_expires_at=NULL,
			source_store_id=NULL,source_root=NULL,source_month=NULL,source_node_id=NULL,updated_at=$3
			WHERE object_id=$4 AND store_id=$5 AND executor_id=$6 AND state='fetching' AND root=$7`, d.Root, inputDirOf(d.Root, w.objectID), dbtx.Now(), w.objectID, w.storeID, executorID, w.root)
		if err != nil {
			return err
		}
		if n, _ := result.RowsAffected(); n == 0 {
			return nil
		}
		var project *string
		if w.projectID != "" {
			project = &w.projectID
		}
		return dbtx.AppendEvent(ctx, tx, "fetch_moved", project, "object", w.objectID, nil, map[string]any{"from": w.storeID, "to": w.storeID, "from_root": w.root, "to_root": d.Root, "bytes": w.bytes})
	}
	for _, w := range fetches {
		room, err := fetchRoomTx(ctx, tx, mine, w.objectID)
		if err != nil {
			return err
		}
		for id, free := range room {
			if free != unknownRoom {
				room[id] = free - raws.ToBring(id)
			}
		}
		d, declaredHere := byID[w.storeID]
		moving := declaredHere && d.MovedFrom != ""
		if declaredHere && !moving && room[w.storeID] >= w.bytes {
			if err := rebase(w, d); err != nil {
				return err
			}
			continue
		}
		var to []machine.Store
		for _, s := range mine {
			if s.ID == w.storeID || room[s.ID] < w.bytes {
				continue
			}
			if len(to) == 0 || room[s.ID] > room[to[0].ID] {
				to = []machine.Store{s}
			}
		}
		moved := false
		for _, s := range to {
			t := dbtx.Now()
			result, err := tx.ExecContext(ctx, `UPDATE object_placements SET store_id=$1,root=$2,path=$3,token_hash=NULL,token_expires_at=NULL,updated_at=$4
				WHERE object_id=$5 AND store_id=$6 AND executor_id=$7 AND state='fetching'
				AND NOT EXISTS(SELECT 1 FROM object_placements o WHERE o.object_id=$5 AND o.store_id=$1)`, s.ID, s.Root, inputDirOf(s.Root, w.objectID), t, w.objectID, w.storeID, executorID)
			if err != nil {
				return err
			}
			if n, _ := result.RowsAffected(); n == 1 {
				moved = true
				var project *string
				if w.projectID != "" {
					project = &w.projectID
				}
				if err = dbtx.AppendEvent(ctx, tx, "fetch_moved", project, "object", w.objectID, nil, map[string]any{"from": w.storeID, "to": s.ID, "bytes": w.bytes}); err != nil {
					return err
				}
			}
			break
		}
		switch {
		case moved || !declaredHere:
		case moving:
			result, err := tx.ExecContext(ctx, `DELETE FROM object_placements p WHERE p.object_id=$1 AND p.store_id=$2 AND p.executor_id=$3 AND p.state='fetching'
				AND EXISTS(SELECT 1 FROM object_placements o JOIN executors x ON x.id=o.executor_id WHERE o.object_id=$1 AND o.store_id<>$2 AND x.node_id=$4)`, w.objectID, w.storeID, executorID, me.nodeID)
			if err != nil {
				return err
			}
			if n, _ := result.RowsAffected(); n == 0 {
				if err := rebase(w, d); err != nil {
					return err
				}
				continue
			}
			var project *string
			if w.projectID != "" {
				project = &w.projectID
			}
			if err = dbtx.AppendEvent(ctx, tx, "fetch_dropped", project, "object", w.objectID, nil, map[string]any{"store_id": w.storeID, "reason": "the store is being moved, and the object is brought to another store of the node"}); err != nil {
				return err
			}
		default:
			if err := rebase(w, d); err != nil {
				return err
			}
		}
	}
	return nil
}

func orderFetchTx(ctx context.Context, tx *sql.Tx, declared []machine.Store, objectID, nodeID string) (bool, error) {
	moving := map[string]bool{}
	for _, d := range declared {
		if d.MovedFrom != "" {
			moving[d.ID] = true
		}
	}
	var there bool
	err := dbtx.EachRow(ctx, tx, `SELECT p.store_id FROM object_placements p JOIN executors x ON x.id=p.executor_id WHERE p.object_id=$1 AND x.node_id=$2`, []any{objectID, nodeID}, func(rows *sql.Rows) error {
		var storeID string
		if err := rows.Scan(&storeID); err != nil {
			return err
		}
		there = there || !moving[storeID]
		return nil
	})
	if err != nil || there {
		return false, err
	}
	s, executorID, _, ok, err := fetchStoreTx(ctx, tx, declared, nodeID, objectID)
	if err != nil || !ok {
		return false, err
	}
	if listed, err := listedSnapshotTx(ctx, tx, objectID); err != nil || listed {
		if err != nil {
			return false, err
		}
		info, err := ExecutorInfoTx(ctx, tx, executorID)
		if err != nil || !info.chains {
			return false, err
		}
	}
	t := dbtx.Now()
	if err := checkMade(recPlacement, "fetching"); err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'fetching',$6,$7)
		ON CONFLICT(object_id,store_id) DO NOTHING`, objectID, s.ID, executorID, s.Root, inputDirOf(s.Root, objectID), t, t)
	if err != nil {
		return false, err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		return false, nil
	}
	var projectID sql.NullString
	if err = tx.QueryRowContext(ctx, `SELECT project_scope_id FROM data_objects WHERE id=$1`, objectID).Scan(&projectID); err != nil {
		return false, err
	}
	var project *string
	if projectID.Valid {
		project = &projectID.String
	}
	for _, d := range declared {
		if !moving[d.ID] || d.ID == s.ID {
			continue
		}
		result, err := tx.ExecContext(ctx, `DELETE FROM object_placements p USING executors x WHERE p.object_id=$1 AND p.store_id=$2 AND p.root=$3 AND p.state='fetching' AND x.id=p.executor_id AND x.node_id=$4`, objectID, d.ID, d.Root, nodeID)
		if err != nil {
			return false, err
		}
		if n, _ := result.RowsAffected(); n != 0 {
			if err = dbtx.AppendEvent(ctx, tx, "fetch_dropped", project, "object", objectID, nil, map[string]any{"store_id": d.ID, "reason": "the store is being moved, and the object is brought to " + s.ID + " instead"}); err != nil {
				return false, err
			}
		}
	}
	return true, dbtx.AppendEvent(ctx, tx, "fetch_ordered", project, "object", objectID, nil, map[string]any{"node": nodeID, "store_id": s.ID, "executor_id": executorID})
}

type FetchRequest struct {
	Project string   `json:"project"`
	Node    string   `json:"node"`
	Data    []string `json:"data,omitempty"`
	Objects []string `json:"objects,omitempty"`
}

type FetchedObject struct {
	ObjectID string `json:"object_id"`
	Ordered  bool   `json:"ordered"`
}

func (s *Store) FetchData(ctx context.Context, req FetchRequest) ([]FetchedObject, error) {
	if len(req.Data)+len(req.Objects) == 0 {
		return nil, fmt.Errorf("%w: a fetch names data or objects", ErrImportRefused)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var projectID string
	err = tx.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, req.Project).Scan(&projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: unknown project %q", ErrImportRefused, req.Project)
	}
	if err != nil {
		return nil, err
	}
	if err = ProjectRemovingTx(ctx, tx, req.Project); err != nil {
		return nil, err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	if _, _, ok, err := placementStoreTx(ctx, tx, declared, req.Node); err != nil || !ok {
		if err == nil {
			err = fmt.Errorf("%w: node %q has no volatile store an executor brings data to", ErrImportRefused, req.Node)
		}
		return nil, err
	}
	var ids []string
	for _, name := range req.Data {
		var id string
		err := tx.QueryRowContext(ctx, `SELECT id FROM data_objects WHERE project_scope_id=$1 AND name=$2 AND state='packed' ORDER BY packed_at DESC,id DESC LIMIT 1`, projectID, name).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: the project has no packed data %q", ErrImportRefused, name)
		}
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	for _, id := range req.Objects {
		var found bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM data_objects WHERE project_scope_id=$1 AND id=$2 AND state='packed')`, projectID, id).Scan(&found); err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("%w: the project has no packed object %q", ErrImportRefused, id)
		}
		ids = append(ids, id)
	}
	out := make([]FetchedObject, 0, len(ids))
	for _, id := range ids {
		var lifecycle string
		if err := tx.QueryRowContext(ctx, `SELECT lifecycle FROM data_objects WHERE id=$1`, id).Scan(&lifecycle); err != nil {
			return nil, err
		}
		ready, err := readyOnNodeTx(ctx, tx, id, req.Node)
		if err != nil {
			return nil, err
		}
		if lifecycle == LifecycleTemporal && !ready {
			if err := askManualFetchTx(ctx, tx, id, req.Node); err != nil {
				return nil, err
			}
			brought, err := bringTemporalTx(ctx, tx, declared, id, req.Node)
			if err != nil {
				return nil, err
			}
			out = append(out, FetchedObject{ObjectID: id, Ordered: brought})
			continue
		}
		ordered, err := orderFetchTx(ctx, tx, declared, id, req.Node)
		if err != nil {
			return nil, err
		}
		out = append(out, FetchedObject{ObjectID: id, Ordered: ordered})
	}
	return out, tx.Commit()
}

type PlacementStatus struct {
	State   string `json:"state"`
	Path    string `json:"path,omitempty"`
	Problem string `json:"problem,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

func (s *Store) DataPlacement(ctx context.Context, objectID, node string) (PlacementStatus, error) {
	var status PlacementStatus
	var objectState, lifecycle, transfer, sourceState string
	var verifiedCopy bool
	err := s.db.QueryRowContext(ctx, `SELECT d.state,d.lifecycle,COALESCE(d.transfer_state,''),d.source_state,
		EXISTS(SELECT 1 FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL) OR d.kind='output' AND COALESCE(d.files,-1)=0 AND d.state='packed'
		FROM data_objects d WHERE d.id=$1`, objectID).Scan(&objectState, &lifecycle, &transfer, &sourceState, &verifiedCopy)
	if errors.Is(err, sql.ErrNoRows) {
		return status, fmt.Errorf("%w: object %s", dbtx.ErrNotFound, objectID)
	}
	if err != nil {
		return status, err
	}
	declared, err := DeclaredStores(ctx, s.db)
	if err != nil {
		return status, err
	}
	byID := map[string]machine.Store{}
	for _, d := range declared {
		byID[d.ID] = d
	}
	best, bestRank := PlacementStatus{}, 99
	err = dbtx.EachRow(ctx, s.db, `SELECT p.store_id,p.root,p.state,p.path FROM object_placements p JOIN executors x ON x.id=p.executor_id
		WHERE p.object_id=$1 AND x.node_id=$2 ORDER BY p.store_id`, []any{objectID, node}, func(rows *sql.Rows) error {
		var storeID, root, state, path string
		if err := rows.Scan(&storeID, &root, &state, &path); err != nil {
			return err
		}
		d, ok := byID[storeID]
		current := !ok || d.Root == root && d.MovedFrom == ""
		rank := 4
		switch {
		case current && state == "ready":
			rank = 0
		case current && state == "fetching":
			rank = 1
		case current:
			rank = 2
		case state == "ready" || state == "fetching":
			rank, state = 3, "fetching"
		}
		if rank < bestRank {
			best, bestRank = PlacementStatus{State: state}, rank
			if rank == 0 {
				best.Path = path
			}
		}
		return nil
	})
	if err != nil {
		return status, err
	}
	status = best
	if status.State == "ready" || bestRank == 3 {
		return status, nil
	}
	if status.State == "" && lifecycle == LifecycleTemporal && objectState == "packed" {
		asked, err := manualFetchAskedTx(ctx, s.db, objectID, node)
		if err != nil {
			return status, err
		}
		if asked {
			detail, waits, err := transferWaitTx(ctx, s.db, declared, objectID, node)
			if err != nil {
				return status, err
			}
			if waits {
				return PlacementStatus{State: "fetching", Detail: detail}, nil
			}
		}
	}
	switch {
	case objectState == "abandoned":
		return PlacementStatus{State: "abandoned", Problem: "the object was abandoned"}, nil
	case objectState != "packed":
		status.Problem = "the object is not packed"
	case status.State == "":
		status.Problem = "no placement was ordered or it was removed"
	case status.State == "evicting":
		status.Problem = "the placement is being evicted"
	case lifecycle == LifecycleTemporal && transfer != transferPacking && transfer != transferPacked:
		status.Problem = "the object has no transfer pack"
	case sourceState != "present" && sourceState != SourceDeleting && !verifiedCopy:
		status.Problem = "there is no pack to fetch"
	}
	if status.Problem != "" {
		status.State = "failed"
	}
	return status, nil
}

func (s *Store) FetchesToMake(ctx context.Context, executorID string) ([]FetchOrder, error) {
	var out []FetchOrder
	err := dbtx.ReadFirst(ctx, s.db, func(tx *sql.Tx) (err error) {
		out, err = s.fetchesToMakeTx(ctx, tx, executorID)
		return err
	})
	return out, err
}

func (s *Store) fetchesToMakeTx(ctx context.Context, tx *sql.Tx, executorID string) ([]FetchOrder, error) {
	var err error
	me, err := ExecutorInfoTx(ctx, tx, executorID)
	if err != nil {
		return nil, err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	byID := map[string]machine.Store{}
	for _, d := range declared {
		byID[d.ID] = d
	}
	if err = moveWaitingFetchesTx(ctx, tx, me, executorID, declared, byID); err != nil {
		return nil, err
	}
	type row struct {
		order                                          FetchOrder
		packExecutor, packStore, packRoot, sourceState string
	}
	var rows []row
	err = dbtx.EachRow(ctx, tx, `SELECT p.object_id,p.store_id,p.root,d.pack_bytes,COALESCE(d.content_bytes,0),d.pack_sha256,d.manifest_sha256,d.executor_id,d.store_id,d.root,d.source_state,
		d.kind='output' AND COALESCE(d.files,-1)=0
		FROM object_placements p JOIN data_objects d ON d.id=p.object_id WHERE p.executor_id=$1 AND p.state='fetching' AND d.state='packed' AND (d.lifecycle='durable' OR d.transfer_state='packed') ORDER BY p.created_at,p.object_id`, []any{executorID}, func(r *sql.Rows) error {
		var x row
		if err := r.Scan(&x.order.ObjectID, &x.order.StoreID, &x.order.Root, &x.order.PackBytes, &x.order.ContentBytes, &x.order.PackSHA256, &x.order.ManifestSHA256,
			&x.packExecutor, &x.packStore, &x.packRoot, &x.sourceState, &x.order.Empty); err != nil {
			return err
		}
		rows = append(rows, x)
		return nil
	})
	if err != nil {
		return nil, err
	}
	expires := time.Now().UTC().Add(fetchTokenLife).Format(time.RFC3339Nano)
	out := []FetchOrder{}
	leave := map[string]int64{}
	for _, x := range rows {
		d, ok := byID[x.order.StoreID]
		if !ok || d.Class != machine.StoreVolatile || d.MovedFrom != "" || d.Root != x.order.Root || !me.Serves(d, executorID) {
			continue
		}
		if _, ok := leave[d.ID]; !ok {
			if leave[d.ID], err = LeaveFreeTx(ctx, tx, d, time.Now()); err != nil {
				return nil, err
			}
		}
		x.order.LeaveFree = leave[d.ID]
		if x.order.Empty {
			out = append(out, x.order)
			continue
		}
		local, remote, err := fetchSourcesTx(ctx, tx, me, executorID, byID, x.order.ObjectID, x.packStore, x.packRoot, x.sourceState)
		if err != nil {
			return nil, err
		}
		if len(local) == 0 && len(remote) == 0 {
			continue
		}
		o := x.order
		if o.PresentListed, err = listedSnapshotTx(ctx, tx, o.ObjectID); err != nil {
			return nil, err
		}
		if o.PresentListed && !me.chains {
			continue
		}
		chain, ok, err := chainPartsTx(ctx, tx, me, executorID, byID, o.ObjectID, placementPartToken(ctx, tx, o.ObjectID, o.StoreID, expires))
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		o.Chain = chain
		switch {
		case len(local) > 0:
			o.Source = local[0].src
			if _, err = tx.ExecContext(ctx, `UPDATE object_placements SET token_hash=NULL,token_expires_at=NULL,source_store_id=$1,source_root=$2,source_month=$3,source_node_id=$4,updated_at=$5
				WHERE object_id=$6 AND store_id=$7`, o.Source.StoreID, o.Source.Root, dbtx.Nullable(o.Source.Month), me.nodeID, dbtx.Now(), o.ObjectID, o.StoreID); err != nil {
				return nil, err
			}
		case len(remote) > 0:
			chosen := chooseRemote(remote)
			o.Source = chosen.src
			if o.Source.Addr != "" {
				token, hash, err := dbtx.NewSecret("kairo_fetch_")
				if err != nil {
					return nil, err
				}
				if _, err = tx.ExecContext(ctx, `UPDATE object_placements SET token_hash=$1,token_expires_at=$2,source_store_id=$3,source_root=$4,source_month=$5,source_node_id=$6,updated_at=$7
					WHERE object_id=$8 AND store_id=$9`, hash, expires, o.Source.StoreID, o.Source.Root, dbtx.Nullable(o.Source.Month), chosen.node, dbtx.Now(), o.ObjectID, o.StoreID); err != nil {
					return nil, err
				}
				o.Source.Token = token
			}
		default:
			continue
		}
		out = append(out, o)
	}
	landings, err := landingFetchOrdersTx(ctx, tx, me, executorID, byID)
	if err != nil {
		return nil, err
	}
	for i := range landings {
		d, ok := byID[landings[i].StoreID]
		if !ok {
			continue
		}
		if _, ok := leave[d.ID]; !ok {
			if leave[d.ID], err = LeaveFreeTx(ctx, tx, d, time.Now()); err != nil {
				return nil, err
			}
		}
		landings[i].LeaveFree = leave[d.ID]
	}
	out = append(out, landings...)
	return out, nil
}

func (s *Store) RecordFetch(ctx context.Context, made FetchMade) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if made.RunID != "" {
		if err := recordLandingTx(ctx, tx, made); err != nil {
			return err
		}
		return tx.Commit()
	}
	var executorID, root, state string
	var projectID sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT p.executor_id,p.root,p.state,d.project_scope_id FROM object_placements p JOIN data_objects d ON d.id=p.object_id
		WHERE p.object_id=$1 AND p.store_id=$2 FOR UPDATE OF p`, made.ObjectID, made.StoreID).Scan(&executorID, &root, &state, &projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return dbtx.ErrNotFound
	}
	if err != nil {
		return err
	}
	switch {
	case executorID != made.ExecutorID:
		return fmt.Errorf("object %s is executor %s's to bring to %s, not %s's", made.ObjectID, executorID, made.StoreID, made.ExecutorID)
	case machine.StoreRootKey(made.Path) != machine.StoreRootKey(inputDirOf(root, made.ObjectID)):
		return fmt.Errorf("object %s brought to %s, not <root>/inputs/<object id> under %s", made.ObjectID, made.Path, root)
	case made.Bytes < 0:
		return fmt.Errorf("object %s: impossible size", made.ObjectID)
	}
	if state != "fetching" {
		return tx.Commit()
	}
	t := dbtx.Now()
	if err := checkTransition(recPlacement, state, "ready"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE object_placements SET state='ready',bytes=$1,token_hash=NULL,token_expires_at=NULL,ready_at=$2,updated_at=$3 WHERE object_id=$4 AND store_id=$5`,
		made.Bytes, t, t, made.ObjectID, made.StoreID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM placement_parts WHERE object_id=$1 AND store_id=$2`, made.ObjectID, made.StoreID); err != nil {
		return err
	}
	var project *string
	if projectID.Valid {
		project = &projectID.String
	}
	if err = dbtx.AppendEvent(ctx, tx, "fetched", project, "object", made.ObjectID, nil, map[string]any{"store_id": made.StoreID, "path": made.Path, "bytes": made.Bytes}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) OrderInputFetches(ctx context.Context) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	type waiting struct{ id, project, selector, inputs string }
	var found []waiting
	err = dbtx.EachRow(ctx, tx, `SELECT e.id,e.project_scope_id,e.executor_selector_json,e.inputs_json FROM execution_requests e WHERE e.state='waiting' AND e.inputs_json IS NOT NULL AND `+executionGateOpenSQL, nil, func(rows *sql.Rows) error {
		var w waiting
		if err := rows.Scan(&w.id, &w.project, &w.selector, &w.inputs); err != nil {
			return err
		}
		found = append(found, w)
		return nil
	})
	if err != nil || len(found) == 0 {
		return err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	for _, w := range found {
		node := selectors.Node(w.selector)
		if node == "" {
			continue
		}
		inputs, err := decodeInputs(w.inputs)
		if err != nil {
			continue
		}
		for _, in := range inputs {
			src, err := InputSourceTx(ctx, tx, declared, w.project, in)
			if err != nil {
				return err
			}
			if src.On(node) || src.objectID == "" || !src.packed {
				continue
			}
			if _, err = orderFetchTx(ctx, tx, declared, src.objectID, node); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}
