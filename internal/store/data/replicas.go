package data

import (
	"context"
	"database/sql"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

// Replicas (DataPolicy.Replicas): a durable object is kept on every durable
// store, not on one only, so that losing a store (a disk deleted or failed)
// loses none of what Kairo keeps. Once an object has its first verified
// copy, each other durable store without a copy of it takes one if it has
// room above the reserve and shedding margin and has not shed that object in
// the last 24 hours. Room is short, so the objects least protected go first:
// those whose copies are on the fewest hosts (machine.Host: a disk's host
// failing, or being wiped, loses every copy on it), then those with the
// fewest copies, then the smallest, a few at a time (replicaBatch).
// Without replicas, an object keeps one durable copy; the only copies made
// of a verified one are of an object whose good copies are all on drained
// stores (machine.Store.Drain), onto one store not drained, before those go.
// Copies on drained stores count for neither.
// An object nowhere durable yet goes before any replica (CopiesToMake).
// A replica is read from a durable copy on the node of the executor making
// it (the pack may be gone by then), else from one on another node, through
// the pack server of the agent that made that copy (pack_addr), with a
// token for that copy (object_copies.source_*).

// replicaBatch bounds the replicas one CopiesToMake orders.
const replicaBatch = 50

// orderReplicasTx orders, for executor me, replicas of objects with a
// verified copy onto the durable stores it serves without a copy of them
// (targets in order, room as copyRoomTx says, less the shedding margin and
// what it orders), the least protected first (copies counted on the durable
// stores as declared, not drained); with replicas off, only a copy onto one
// of them of each object whose good copies are all on drained stores.
func orderReplicasTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID string, targets, declared []machine.Store, room map[string]int64, t string, replicas bool) error {
	var eligible []machine.Store
	var eligibleIDs []string
	for _, s := range targets {
		if !me.Serves(s, executorID) {
			continue
		}
		if room[s.ID] == unknownRoom || room[s.ID] >= ShedMinShort {
			eligible = append(eligible, s)
			eligibleIDs = append(eligibleIDs, s.ID)
		}
	}
	if len(eligible) == 0 {
		return nil // nowhere here to replicate to
	}
	durableIDs, durableRoots, durableHosts, err := durableStoreHostsTx(ctx, tx, declared)
	if err != nil {
		return err
	}
	type candidate struct {
		id, created, projectID string
		bytes                  int64
		blocked                map[string]bool
	}
	var candidates []candidate
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.created_at,COALESCE(d.project_scope_id,''),COALESCE(d.pack_bytes,0),COALESCE(b.stores,'')
		FROM data_objects d CROSS JOIN LATERAL (
			SELECT string_agg(store_id,',') AS stores, COUNT(*) AS n FROM (
				SELECT c.store_id FROM object_copies c WHERE c.object_id=d.id AND c.store_id=ANY($1::text[])
				UNION
				SELECT e.payload_json::jsonb->>'store_id' FROM coordination_events e WHERE e.event_type='copy_shed' AND e.aggregate_id=d.id
				AND e.payload_json::jsonb->>'store_id'=ANY($1::text[]) AND e.created_at::timestamptz>$3::text::timestamptz-INTERVAL '24 hours'
			) blocked
		) b CROSS JOIN LATERAL (
			SELECT COUNT(DISTINCT h.host) AS hosts, COUNT(*) AS copies FROM object_copies v JOIN unnest($4::text[],$5::text[],$7::text[]) AS h(store_id,host,root) ON h.store_id=v.store_id AND h.root=v.root
			WHERE v.object_id=d.id AND v.state='verified' AND v.check_problem IS NULL
		) p
		WHERE d.state='packed' AND d.lifecycle='durable' AND b.n<$2
		AND EXISTS(SELECT 1 FROM object_copies v WHERE v.object_id=d.id AND v.state='verified' AND v.check_problem IS NULL)
		AND ($6 OR p.copies=0 AND NOT EXISTS(SELECT 1 FROM object_copies m WHERE m.object_id=d.id AND m.state='copying' AND m.store_id=ANY($4::text[])))
		ORDER BY p.hosts,p.copies,d.pack_bytes,d.id LIMIT 2000`, []any{eligibleIDs, len(eligible), t, durableIDs, durableHosts, replicas, durableRoots}, func(rows *sql.Rows) error {
		var c candidate
		var blocked string
		if err := rows.Scan(&c.id, &c.created, &c.projectID, &c.bytes, &blocked); err != nil {
			return err
		}
		c.blocked = map[string]bool{}
		for _, id := range strings.Split(blocked, ",") {
			c.blocked[id] = true
		}
		candidates = append(candidates, c)
		return nil
	})
	if err != nil {
		return err
	}
	ordered := 0
	for _, c := range candidates {
		if ordered >= replicaBatch {
			break
		}
		for _, target := range eligible {
			available := room[target.ID]
			if available != unknownRoom {
				// The margin limits replicas, not the room shedding sees.
				available -= ShedMinShort
			}
			if c.blocked[target.ID] || available < c.bytes {
				continue
			}
			month := c.created[0:4] + c.created[5:7]
			if err := checkMade(recCopy, "copying"); err != nil {
				return err
			}
			result, err := tx.ExecContext(ctx, `INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'copying',$6,$7)
				ON CONFLICT(object_id,store_id) DO NOTHING`, c.id, target.ID, executorID, target.Root, month, t, t)
			if err != nil {
				return err
			}
			if n, _ := result.RowsAffected(); n == 0 {
				continue
			}
			if room[target.ID] != unknownRoom {
				room[target.ID] -= c.bytes
			}
			var project *string
			if c.projectID != "" {
				project = &c.projectID
			}
			if err = dbtx.AppendEvent(ctx, tx, "copy_ordered", project, "object", c.id, nil, map[string]any{"store_id": target.ID, "executor_id": executorID, "replica": true}); err != nil {
				return err
			}
			ordered++
			if !replicas {
				break // one copy, off the drained stores
			}
		}
	}
	return nil
}

// durableStoreHostsTx are the durable stores as declared (neither being moved
// nor drained) and, in the same order, their declared roots (a copy recorded
// at another root is none of theirs) and the host each is on (nodeHostsTx).
func durableStoreHostsTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store) (ids, roots, hosts []string, err error) {
	hostOf, err := nodeHostsTx(ctx, q)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, s := range declared {
		if s.Class != machine.StoreDurable || s.MovedFrom != "" || s.Drain {
			continue
		}
		ids, roots, hosts = append(ids, s.ID), append(roots, s.Root), append(hosts, hostOf(s.Node))
	}
	return ids, roots, hosts, nil
}

// nodeHostsTx is the host a node is on, as copies are counted (replicas and
// shedding alike): the declared host whose nodes include it, else the node
// itself ("node:" and its id).
func nodeHostsTx(ctx context.Context, q dbtx.Queryer) (func(node string) string, error) {
	hosts, err := dbtx.DeclaredHosts(ctx, q)
	if err != nil {
		return nil, err
	}
	of := map[string]string{}
	for _, h := range hosts {
		for _, n := range h.Nodes {
			of[n] = h.ID
		}
	}
	return func(node string) string {
		if host := of[node]; host != "" {
			return host
		}
		return "node:" + node
	}, nil
}

// remoteCopyTx is a verified copy of objectID on a durable store as declared
// that executor me does not serve, read through the pack server of whoever
// serves that store now (storeServerTx): where a replica is read when no copy
// is on me's node.
func remoteCopyTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID, objectID string, byID map[string]machine.Store) (CopySource, string, bool, error) {
	type copyRow struct{ storeID, root, month string }
	var rows []copyRow
	err := dbtx.EachRow(ctx, tx, `SELECT c.store_id,c.root,c.month FROM object_copies c
		WHERE c.object_id=$1 AND c.state='verified' AND c.check_problem IS NULL ORDER BY c.store_id`, []any{objectID}, func(r *sql.Rows) error {
		var c copyRow
		if err := r.Scan(&c.storeID, &c.root, &c.month); err != nil {
			return err
		}
		rows = append(rows, c)
		return nil
	})
	if err != nil {
		return CopySource{}, "", false, err
	}
	for _, c := range rows {
		d, ok := byID[c.storeID]
		if !ok || d.Class != machine.StoreDurable || d.Root != c.root || d.MovedFrom != "" || me.Serves(d, executorID) {
			continue
		}
		server, found, err := storeServerTx(ctx, tx, d)
		if err != nil {
			return CopySource{}, "", false, err
		}
		if found {
			return CopySource{StoreID: c.storeID, Root: c.root, Month: c.month, Addr: server.attrs["pack_addr"]}, server.nodeID, true, nil
		}
	}
	return CopySource{}, "", false, nil
}

// localCopiesTx is, for each object executor me is copying, a verified copy
// of it on a durable store me serves at its declared root: where a replica of
// it is read.
func localCopiesTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID string, byID map[string]machine.Store) (map[string]CopySource, error) {
	out := map[string]CopySource{}
	err := dbtx.EachRow(ctx, tx, `SELECT c.object_id,c.store_id,c.root,c.month FROM object_copies c
		WHERE c.state='verified' AND c.object_id IN (SELECT object_id FROM object_copies WHERE executor_id=$1 AND state='copying')
		ORDER BY c.object_id,c.store_id`, []any{executorID}, func(rows *sql.Rows) error {
		var objectID, storeID, root, month string
		if err := rows.Scan(&objectID, &storeID, &root, &month); err != nil {
			return err
		}
		if d, ok := byID[storeID]; ok && d.Class == machine.StoreDurable && d.Root == root && d.MovedFrom == "" && me.Serves(d, executorID) {
			if _, have := out[objectID]; !have {
				out[objectID] = CopySource{Local: true, StoreID: storeID, Root: root, Month: month}
			}
		}
		return nil
	})
	return out, err
}
