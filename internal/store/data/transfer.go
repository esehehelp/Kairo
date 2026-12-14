package data

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const (
	transferPacking  = "packing"
	transferPacked   = "packed"
	transferDropping = "dropping"
)

func bringTemporalTx(ctx context.Context, tx *sql.Tx, declared []machine.Store, objectID, node string) (bool, error) {
	var state, lifecycle, sourceState string
	var transfer, projectID sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT state,lifecycle,source_state,transfer_state,project_scope_id FROM data_objects WHERE id=$1 FOR UPDATE`, objectID).
		Scan(&state, &lifecycle, &sourceState, &transfer, &projectID)
	if err != nil {
		return false, err
	}
	if lifecycle != LifecycleTemporal || sourceState != "present" {
		return false, nil
	}
	if state == "packing" {
		return packingOnDeclaredTx(ctx, tx, declared, objectID)
	}
	if state != "packed" {
		return false, nil
	}
	switch transfer.String {
	case "":
		if ok, err := nodeCanTakeTx(ctx, tx, declared, objectID, node); err != nil || !ok {
			return true, err
		}
		if err := checkTransition(recTransfer, transfer.String, transferPacking); err != nil {
			return false, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET transfer_state=$1,updated_at=$2 WHERE id=$3`, transferPacking, dbtx.Now(), objectID); err != nil {
			return false, err
		}
		var project *string
		if projectID.Valid {
			project = &projectID.String
		}
		return true, dbtx.AppendEvent(ctx, tx, "transfer_ordered", project, "object", objectID, nil, map[string]any{"node": node})
	case transferPacked:
		_, err = orderFetchTx(ctx, tx, declared, objectID, node)
		return true, err
	}
	return true, nil
}

const unreachableFetchAge = time.Hour

func dropUnreachableFetchesTx(ctx context.Context, tx *sql.Tx, wanted map[string]bool, before time.Time) error {
	type stuck struct {
		objectID, storeID, executorID string
		projectID                     sql.NullString
	}
	var found []stuck
	err := dbtx.EachRow(ctx, tx, `SELECT p.object_id,p.store_id,p.executor_id,d.project_scope_id FROM object_placements p JOIN data_objects d ON d.id=p.object_id
		WHERE p.state='fetching' AND d.lifecycle='temporal' AND p.created_at::timestamptz<$1::timestamptz
		AND COALESCE(d.transfer_state,'') NOT IN('packing','packed')
		AND NOT EXISTS(SELECT 1 FROM object_copies c WHERE c.object_id=d.id AND c.state='verified' AND c.check_problem IS NULL)
		AND NOT EXISTS(SELECT 1 FROM manual_fetches m WHERE m.object_id=d.id)
		ORDER BY p.created_at,p.object_id`, []any{before.UTC().Format(time.RFC3339Nano)}, func(rows *sql.Rows) error {
		var s stuck
		if err := rows.Scan(&s.objectID, &s.storeID, &s.executorID, &s.projectID); err != nil {
			return err
		}
		if !wanted[s.objectID] {
			found = append(found, s)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, s := range found {
		result, err := tx.ExecContext(ctx, `DELETE FROM object_placements WHERE object_id=$1 AND store_id=$2 AND executor_id=$3 AND state='fetching'`, s.objectID, s.storeID, s.executorID)
		if err != nil {
			return err
		}
		if n, _ := result.RowsAffected(); n != 1 {
			continue
		}
		var project *string
		if s.projectID.Valid {
			project = &s.projectID.String
		}
		if err = dbtx.AppendEvent(ctx, tx, "fetch_dropped", project, "object", s.objectID, nil, map[string]any{"store_id": s.storeID,
			"reason": "temporal data no waiting work reads, which nothing can bring: no good copy, no transfer pack"}); err != nil {
			return err
		}
	}
	return nil
}

func dropTransfersTx(ctx context.Context, tx *sql.Tx, wanted map[string]bool) error {
	var packed []string
	err := dbtx.EachRow(ctx, tx, `SELECT d.id FROM data_objects d WHERE d.transfer_state=$1
		AND NOT EXISTS(SELECT 1 FROM object_placements p WHERE p.object_id=d.id AND p.state='fetching')
		AND NOT EXISTS(SELECT 1 FROM output_landings l WHERE l.object_id=d.id AND l.state IN `+landingLive+`)`, []any{transferPacked}, func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		if !wanted[id] {
			packed = append(packed, id)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, id := range packed {
		if err := checkTransition(recTransfer, transferPacked, transferDropping); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET transfer_state=$1,updated_at=$2 WHERE id=$3 AND transfer_state=$4`, transferDropping, dbtx.Now(), id, transferPacked); err != nil {
			return err
		}
	}
	return nil
}

func recordTransferTx(ctx context.Context, tx *sql.Tx, made PackMade, root string, projectID sql.NullString) error {
	var lifecycle string
	var transfer, listSHA, packSHA sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT lifecycle,transfer_state,manifest_sha256,pack_sha256 FROM data_objects WHERE id=$1`, made.ObjectID).
		Scan(&lifecycle, &transfer, &listSHA, &packSHA); err != nil {
		return err
	}
	if lifecycle != LifecycleTemporal {
		return fmt.Errorf("object %s is %s: only temporal data is packed for a move", made.ObjectID, lifecycle)
	}
	var project *string
	if projectID.Valid {
		project = &projectID.String
	}
	t := dbtx.Now()
	if made.Dropped {
		if transfer.String != transferDropping {
			return tx.Commit()
		}
		if err := checkTransition(recTransfer, transfer.String, noRecord); err != nil {
			return err
		}
		var nodeID string
		var freed int64
		if err := tx.QueryRowContext(ctx, `SELECT x.node_id,COALESCE(d.pack_bytes,0) FROM data_objects d JOIN executors x ON x.id=d.executor_id WHERE d.id=$1`, made.ObjectID).Scan(&nodeID, &freed); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET transfer_state=NULL,pack_path=NULL,pack_bytes=0,pack_sha256=NULL,updated_at=$1 WHERE id=$2`, t, made.ObjectID); err != nil {
			return err
		}
		if err := requestTrimTx(ctx, tx, nodeID, freed, t); err != nil {
			return err
		}
		if err := dbtx.AppendEvent(ctx, tx, "transfer_dropped", project, "object", made.ObjectID, nil, nil); err != nil {
			return err
		}
		if err := moveDroppedTx(ctx, tx, made, project); err != nil {
			return err
		}
		return tx.Commit()
	}
	switch {
	case transfer.String == transferPacked && packSHA.String == made.PackSHA256:
		return tx.Commit()
	case transfer.String != transferPacking:
		return fmt.Errorf("object %s is not to be packed for a move (%s)", made.ObjectID, transfer.String)
	case made.ManifestSHA256 != listSHA.String:
		return fmt.Errorf("object %s changed since it was identified: its pack lists other files (sha256 %s, identity %s)", made.ObjectID, made.ManifestSHA256, listSHA.String)
	case !machine.IsPackPath(made.PackPath, root, made.ObjectID, ""):
		return fmt.Errorf("pack %s of object %s is not <root>/packs/<object id>.tar.zst under %s", made.PackPath, made.ObjectID, root)
	case !sha256Hex.MatchString(made.PackSHA256):
		return fmt.Errorf("pack of object %s: its sha256 is not 64 hex digits", made.ObjectID)
	case made.PackBytes <= 0:
		return fmt.Errorf("pack of object %s: impossible size", made.ObjectID)
	}
	if err := checkTransition(recTransfer, transfer.String, transferPacked); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET transfer_state=$1,pack_path=$2,pack_bytes=$3,pack_sha256=$4,updated_at=$5 WHERE id=$6`,
		transferPacked, made.PackPath, made.PackBytes, made.PackSHA256, t, made.ObjectID); err != nil {
		return err
	}
	if err := dbtx.AppendEvent(ctx, tx, "transfer_packed", project, "object", made.ObjectID, nil, map[string]any{"pack_bytes": made.PackBytes, "pack_sha256": made.PackSHA256}); err != nil {
		return err
	}
	return tx.Commit()
}

func packingOnDeclaredTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, objectID string) (bool, error) {
	var storeID, problem sql.NullString
	if err := q.QueryRowContext(ctx, `SELECT store_id,pack_problem FROM data_objects WHERE id=$1`, objectID).Scan(&storeID, &problem); err != nil {
		return false, err
	}
	if problem.Valid || !storeID.Valid {
		return false, nil
	}
	for _, d := range declared {
		if d.ID == storeID.String {
			return true, nil
		}
	}
	return false, nil
}

func transferWaitTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, objectID, node string) (string, bool, error) {
	var state, sourceState string
	var transfer sql.NullString
	var from sql.NullString
	err := q.QueryRowContext(ctx, `SELECT d.state,d.source_state,d.transfer_state,x.node_id FROM data_objects d LEFT JOIN executors x ON x.id=d.executor_id WHERE d.id=$1`, objectID).
		Scan(&state, &sourceState, &transfer, &from)
	if err != nil || sourceState != "present" {
		return "", false, err
	}
	if state == "packing" {
		waits, err := packingOnDeclaredTx(ctx, q, declared, objectID)
		if err != nil || !waits {
			return "", false, err
		}
		return "temporal data, being identified on " + from.String + " before it is brought to " + node, true, nil
	}
	if state != "packed" {
		return "", false, nil
	}
	switch transfer.String {
	case transferPacked:
		var fetching bool
		if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM object_placements p JOIN executors x ON x.id=p.executor_id WHERE p.object_id=$1 AND x.node_id=$2 AND p.state='fetching')`, objectID, node).Scan(&fetching); err != nil {
			return "", false, err
		}
		if !fetching {
			_, _, room, fits, err := fetchStoreTx(ctx, q, declared, node, objectID)
			if err != nil {
				return "", false, err
			}
			if !fits && room.StoreID != "" {
				need, err := FetchNeedTx(ctx, q, objectID)
				if err != nil {
					return "", false, err
				}
				return fmt.Sprintf("temporal data on %s, which %s cannot hold: %d bytes to bring; %s", from.String, node, need, room), true, nil
			}
		}
		return "temporal data, being brought to " + node + " from " + from.String, true, nil
	case transferDropping:
		return "temporal data, to be packed again on " + from.String + " and brought to " + node, true, nil
	case "":
		why, err := whyNodeCannotTakeTx(ctx, q, declared, objectID, node)
		if err != nil {
			return "", false, err
		}
		if why != "" {
			return "temporal data on " + from.String + ", not packed to be brought to " + node + ": " + why, true, nil
		}
	}
	return "temporal data, being packed on " + from.String + " to be brought to " + node, true, nil
}

func nodeCanTakeTx(ctx context.Context, tx *sql.Tx, declared []machine.Store, objectID, node string) (bool, error) {
	why, err := whyNodeCannotTakeTx(ctx, tx, declared, objectID, node)
	return why == "" && err == nil, err
}

func whyNodeCannotTakeTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, objectID, node string) (string, error) {
	d, executorID, room, fits, err := fetchStoreTx(ctx, q, declared, node, objectID)
	switch {
	case err != nil:
		return "", err
	case room.StoreID == "":
		return node + " has no store to bring it to", nil
	case !room.Known:
		return "the room of store " + room.StoreID + " is not observed", nil
	case !fits:
		need, err := FetchNeedTx(ctx, q, objectID)
		if err != nil {
			return "", err
		}
		held, err := roomHeldByTx(ctx, q, declared, d, executorID, objectID)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s cannot hold it: %d bytes to bring; %s%s", node, need, room, held), nil
	}
	refusals, err := FetchRefusalsTx(ctx, q, declared, time.Now().Add(-RefusalMemory))
	if err != nil {
		return "", err
	}
	return refusals[objectID][node], nil
}

const roomHoldersShown = 5

func roomHeldByTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, d machine.Store, executorID, objectID string) (string, error) {
	type holder struct {
		id    string
		bytes int64
	}
	var fetches, kept []holder
	err := dbtx.EachRow(ctx, q, `SELECT p.object_id FROM object_placements p
		WHERE p.store_id=$1 AND p.root=$2 AND p.state='fetching' AND p.object_id<>$3`, []any{d.ID, d.Root, objectID}, func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		fetches = append(fetches, holder{id: id})
		return nil
	})
	if err != nil {
		return "", err
	}
	for i := range fetches {
		if fetches[i].bytes, err = FetchNeedTx(ctx, q, fetches[i].id); err != nil {
			return "", err
		}
	}
	var nodeID string
	if err := q.QueryRowContext(ctx, `SELECT node_id FROM executors WHERE id=$1`, executorID).Scan(&nodeID); err != nil {
		return "", err
	}
	candidates, err := evictionsOnStoreTx(ctx, q, d, executorID, false)
	if err != nil {
		return "", err
	}
	evictable, err := evictablesTx(ctx, q, declared, nodeID, d, candidates)
	if err != nil {
		return "", err
	}
	for i, o := range candidates {
		if !evictable[i] && o.ObjectID != objectID {
			kept = append(kept, holder{o.ObjectID, o.Bytes})
		}
	}
	var parts []string
	for _, l := range []struct {
		what string
		list []holder
	}{{"being fetched there", fetches}, {"kept there for work waiting to read it or as data the store owns", kept}} {
		if len(l.list) == 0 {
			continue
		}
		sort.Slice(l.list, func(i, j int) bool {
			if l.list[i].bytes != l.list[j].bytes {
				return l.list[i].bytes > l.list[j].bytes
			}
			return l.list[i].id < l.list[j].id
		})
		var named []string
		for i, h := range l.list {
			if i == roomHoldersShown {
				named = append(named, fmt.Sprintf("%d more", len(l.list)-i))
				break
			}
			named = append(named, fmt.Sprintf("%s (%d bytes)", h.id, h.bytes))
		}
		parts = append(parts, l.what+": "+strings.Join(named, ", "))
	}
	if len(parts) == 0 {
		return "", nil
	}
	return "; " + strings.Join(parts, "; "), nil
}
