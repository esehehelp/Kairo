package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"kairo/internal/id"
	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

const ObjectOutputMove = "output-move"

const (
	LandingWaiting  = "waiting"
	LandingPacking  = "packing"
	LandingBringing = "bringing"
	LandingPlaced   = "placed"
	LandingDone     = "done"
	LandingFailed   = "failed"

	landingMove       = "move"
	LandingCheckpoint = "checkpoint"
)

const landingLive = `('waiting','packing','bringing')`

func moveSourceID(runID, executionID string) string { return runID + "~" + executionID }

func runOfMove(sourceID string) string {
	run, _, _ := strings.Cut(sourceID, "~")
	return run
}

const (
	landingWaitMost   = 6 * time.Hour
	landingNoRoomMost = 15 * time.Minute
	landingRetryAfter = 10 * time.Minute
	landingRetries    = 3
)

func retryLandingsTx(ctx context.Context, tx *sql.Tx, t string) error {
	type again struct{ executionID, projectID string }
	var due []again
	err := dbtx.EachRow(ctx, tx, `UPDATE output_landings l SET state=$1,problem=NULL,problem_at=NULL,bringing_at=NULL,object_id=NULL,store_id=NULL,executor_id=NULL,bytes=NULL,
		token_hash=NULL,token_expires_at=NULL,retry_at=NULL,tries=l.tries+1,created_at=$2,updated_at=$2
		FROM execution_requests e WHERE e.id=l.execution_id AND e.state='waiting' AND l.state=$3 AND l.retry_at IS NOT NULL AND l.retry_at::timestamptz<=$4::text::timestamptz
		RETURNING l.execution_id,e.project_scope_id`, []any{LandingWaiting, t, LandingFailed, t}, func(rows *sql.Rows) error {
		var a again
		if err := rows.Scan(&a.executionID, &a.projectID); err != nil {
			return err
		}
		due = append(due, a)
		return nil
	})
	if err != nil {
		return err
	}
	for _, a := range due {
		if err := dbtx.AppendEvent(ctx, tx, "output_landing_retried", &a.projectID, "execution", a.executionID, nil, nil); err != nil {
			return err
		}
	}
	return nil
}

func landingDeadline(bytes int64) time.Duration {
	return max(time.Hour, 4*time.Duration(float64(max(bytes, 0))/50e6*float64(time.Second)))
}

type OutputHome struct {
	RunID, StoreID, ExecutorID, NodeID, Root, Path string
	Bytes                                          int64
}

func RunOutputHomeTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, runID string) (OutputHome, bool, error) {
	h := OutputHome{RunID: runID}
	err := q.QueryRowContext(ctx, `SELECT o.store_id,o.executor_id,x.node_id,o.root,o.path,COALESCE(o.bytes,0) FROM run_outputs o JOIN executors x ON x.id=o.executor_id
		WHERE o.run_id=$1 AND o.state='active' ORDER BY o.updated_at DESC LIMIT 1`, runID).Scan(&h.StoreID, &h.ExecutorID, &h.NodeID, &h.Root, &h.Path, &h.Bytes)
	if errors.Is(err, sql.ErrNoRows) {
		return h, false, nil
	}
	if err != nil {
		return h, false, err
	}
	return h, OutputOwnership(declared, h.NodeID, h.StoreID, h.Root, h.Path, runID) == "", nil
}

func landingStoreTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, node, named, objectID string, need int64) (machine.Store, string, bool, error) {
	if named == "" {
		return placementStoreWithRoomTx(ctx, q, declared, node, objectID, need)
	}
	stores, err := placementStoresTx(ctx, q, declared, node)
	if err != nil {
		return machine.Store{}, "", false, err
	}
	for _, s := range stores {
		if s.store.ID != named {
			continue
		}
		room, err := fetchRoomTx(ctx, q, []machine.Store{s.store}, objectID)
		if err != nil || room[s.store.ID] < max(need, 1) {
			return machine.Store{}, "", false, err
		}
		return s.store, s.executor, true, nil
	}
	return machine.Store{}, "", false, nil
}

func OrderOutputMoveTx(ctx context.Context, tx *sql.Tx, executionID, projectID string, home OutputHome, to string, estimate any) (bool, error) {
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return false, err
	}
	var named sql.NullString
	if err = tx.QueryRowContext(ctx, `SELECT store_id FROM execution_requests WHERE id=$1`, executionID).Scan(&named); err != nil {
		return false, err
	}
	objectID := id.New("obj")
	target, executorID, ok, err := landingStoreTx(ctx, tx, declared, to, named.String, objectID, home.Bytes)
	if err != nil || !ok {
		return false, err
	}
	for _, c := range []struct {
		r  lifecycleRecord
		to string
	}{{recObject, "packing"}, {recSource, SourceKept}, {recTransfer, transferPacking}} {
		if err := checkTransition(c.r, noRecord, c.to); err != nil {
			return false, err
		}
	}
	body, err := json.Marshal(estimate)
	if err != nil {
		return false, err
	}
	t := dbtx.Now()
	sourceID := moveSourceID(home.RunID, executionID)
	var moved bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM data_objects WHERE kind=$1 AND source_id=$2 AND store_id=$3)`, ObjectOutputMove, sourceID, home.StoreID).Scan(&moved); err != nil {
		return false, err
	}
	if moved {
		sourceID += "~" + objectID
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,source_state,transfer_state,created_at,updated_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,'packing',$9,$10,$11,$12,$13)`, objectID, ObjectOutputMove, sourceID, home.StoreID, home.ExecutorID,
		home.Root, home.Path, projectID, LifecycleTemporal, SourceKept, transferPacking, t, t); err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO output_landings(execution_id,run_id,reason,from_run_id,from_store_id,object_id,node_id,store_id,executor_id,state,bytes,estimate_json,created_at,updated_at)
		VALUES($1,$2,$3,$2,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
		ON CONFLICT(execution_id) DO UPDATE SET run_id=EXCLUDED.run_id,reason=EXCLUDED.reason,from_run_id=EXCLUDED.from_run_id,from_store_id=EXCLUDED.from_store_id,
		object_id=EXCLUDED.object_id,node_id=EXCLUDED.node_id,store_id=EXCLUDED.store_id,executor_id=EXCLUDED.executor_id,state=EXCLUDED.state,bytes=EXCLUDED.bytes,
		estimate_json=EXCLUDED.estimate_json,problem=NULL,problem_at=NULL,token_hash=NULL,token_expires_at=NULL,source_store_id=NULL,source_root=NULL,source_month=NULL,
		source_node_id=NULL,retry_at=NULL,tries=0,bringing_at=NULL,created_at=EXCLUDED.created_at,updated_at=EXCLUDED.updated_at
		WHERE output_landings.state=$14 AND output_landings.reason=$3`, executionID, home.RunID, landingMove, home.StoreID, objectID, to, target.ID, executorID,
		LandingPacking, home.Bytes, string(body), t, t, LandingFailed)
	if err != nil {
		return false, err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		return false, fmt.Errorf("execution %s already has an output landing under way", executionID)
	}
	if err = dbtx.AppendEvent(ctx, tx, "pack_ordered", &projectID, "object", objectID, nil, map[string]any{"kind": ObjectOutputMove, "source_id": sourceID, "store_id": home.StoreID, "path": home.Path}); err != nil {
		return false, err
	}
	return true, dbtx.AppendEvent(ctx, tx, "output_move_ordered", &projectID, "execution", executionID, nil, map[string]any{
		"run_id": home.RunID, "from_node": home.NodeID, "from_store": home.StoreID, "to_node": to, "to_store": target.ID, "bytes": home.Bytes, "object_id": objectID, "estimate": json.RawMessage(body)})
}

func movePackedTx(ctx context.Context, tx *sql.Tx, objectID string, project *string) error {
	if err := checkTransition(recTransfer, transferPacking, transferPacked); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET transfer_state=$1 WHERE id=$2 AND transfer_state=$3`, transferPacked, objectID, transferPacking); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE output_landings SET state=$1,bringing_at=$2,updated_at=$2 WHERE object_id=$3 AND state=$4`, LandingBringing, dbtx.Now(), objectID, LandingPacking)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		return nil
	}
	return dbtx.AppendEvent(ctx, tx, "output_move_packed", project, "object", objectID, nil, nil)
}

func landingFetchOrdersTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID string, byID map[string]machine.Store) ([]FetchOrder, error) {
	type row struct {
		order                                    FetchOrder
		executionID, kind, sourceState, transfer string
		packStore, packRoot                      string
	}
	var rows []row
	err := dbtx.EachRow(ctx, tx, `SELECT l.execution_id,l.run_id,l.object_id,l.store_id,d.pack_bytes,COALESCE(d.content_bytes,0),d.pack_sha256,d.manifest_sha256,
		d.kind,d.source_state,COALESCE(d.transfer_state,''),d.store_id,d.root,d.kind='output' AND COALESCE(d.files,-1)=0
		FROM output_landings l JOIN data_objects d ON d.id=l.object_id
		WHERE l.executor_id=$1 AND l.state=$2 AND d.state='packed' ORDER BY l.created_at,l.execution_id`, []any{executorID, LandingBringing}, func(r *sql.Rows) error {
		var x row
		if err := r.Scan(&x.executionID, &x.order.RunID, &x.order.ObjectID, &x.order.StoreID, &x.order.PackBytes, &x.order.ContentBytes, &x.order.PackSHA256, &x.order.ManifestSHA256,
			&x.kind, &x.sourceState, &x.transfer, &x.packStore, &x.packRoot, &x.order.Empty); err != nil {
			return err
		}
		rows = append(rows, x)
		return nil
	})
	if err != nil {
		return nil, err
	}
	expires := time.Now().UTC().Add(fetchTokenLife).Format(time.RFC3339Nano)
	var out []FetchOrder
	for _, x := range rows {
		d, ok := byID[x.order.StoreID]
		if !ok || d.Class != machine.StoreVolatile || !me.Serves(d, executorID) {
			continue
		}
		x.order.Root = d.Root
		if x.order.Empty {
			out = append(out, x.order)
			continue
		}
		var sources []CopySource
		addPack := x.kind == ObjectOutputMove && x.transfer == transferPacked || x.kind != ObjectOutputMove && (x.sourceState == SourcePresent || x.sourceState == SourceDeleting)
		if x.kind != ObjectOutputMove {
			err := dbtx.EachRow(ctx, tx, `SELECT c.store_id,c.root,c.month FROM object_copies c WHERE c.object_id=$1 AND c.state='verified' AND c.check_problem IS NULL ORDER BY c.store_id`,
				[]any{x.order.ObjectID}, func(r *sql.Rows) error {
					var src CopySource
					if err := r.Scan(&src.StoreID, &src.Root, &src.Month); err != nil {
						return err
					}
					if s, ok := byID[src.StoreID]; ok && s.Class == machine.StoreDurable && s.Root == src.Root {
						sources = append(sources, src)
					}
					return nil
				})
			if err != nil {
				return nil, err
			}
		}
		if s, ok := byID[x.packStore]; addPack && ok && s.Root == x.packRoot {
			sources = append(sources, CopySource{StoreID: x.packStore, Root: x.packRoot})
		}
		var chosen *CopySource
		var chosenNode string
		for i := range sources {
			s := byID[sources[i].StoreID]
			if me.Serves(s, executorID) {
				sources[i].Local = true
				chosen, chosenNode = &sources[i], me.nodeID
				break
			}
		}
		if chosen == nil {
			for i := range sources {
				info, found, err := storeServerTx(ctx, tx, byID[sources[i].StoreID])
				if err != nil {
					return nil, err
				}
				if found && info.attrs["pack_addr"] != "" {
					sources[i].Addr = info.attrs["pack_addr"]
					chosen, chosenNode = &sources[i], info.nodeID
					break
				}
			}
		}
		if chosen == nil {
			continue
		}
		o := x.order
		if x.kind == ObjectRunSnapshot {
			if !me.landings {
				continue
			}
			if o.PresentListed, err = listedSnapshotTx(ctx, tx, o.ObjectID); err != nil {
				return nil, err
			}
			chain, ok, err := chainPartsTx(ctx, tx, me, executorID, byID, o.ObjectID, landingPartToken(ctx, tx, x.executionID, expires))
			if err != nil {
				return nil, err
			}
			if !ok || !o.PresentListed {
				continue
			}
			o.Chain = chain
		}
		o.Source = *chosen
		hash := any(nil)
		if !o.Source.Local {
			token, h, err := dbtx.NewSecret("kairo_fetch_")
			if err != nil {
				return nil, err
			}
			o.Source.Token, hash = token, h
		}
		tokenExpires := any(nil)
		if hash != nil {
			tokenExpires = expires
		}
		if _, err = tx.ExecContext(ctx, `UPDATE output_landings SET token_hash=$1,token_expires_at=$2,source_store_id=$3,source_root=$4,source_month=$5,source_node_id=$6,updated_at=$7
			WHERE execution_id=$8 AND state=$9`, hash, tokenExpires, o.Source.StoreID, o.Source.Root, dbtx.Nullable(o.Source.Month), chosenNode, dbtx.Now(), x.executionID, LandingBringing); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, nil
}

func landingPartToken(ctx context.Context, tx *sql.Tx, executionID, expires string) partToken {
	return func(partID, hash string, src CopySource, node string) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO landing_parts(execution_id,part_id,token_hash,token_expires_at,source_store_id,source_root,source_month,source_node_id) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
			ON CONFLICT(execution_id,part_id) DO UPDATE SET token_hash=excluded.token_hash,token_expires_at=excluded.token_expires_at,source_store_id=excluded.source_store_id,
			source_root=excluded.source_root,source_month=excluded.source_month,source_node_id=excluded.source_node_id`,
			executionID, partID, hash, expires, src.StoreID, src.Root, dbtx.Nullable(src.Month), node)
		return err
	}
}

func authorizeLandingRead(ctx context.Context, q dbtx.Queryer, nodeID, objectID, token string) (PackRead, string, error) {
	var read PackRead
	var month sql.NullString
	var expires string
	err := q.QueryRowContext(ctx, `SELECT l.source_store_id,l.source_root,l.source_month,l.token_expires_at FROM output_landings l
		WHERE l.object_id=$1 AND l.token_hash=$2 AND l.state=$3 AND l.source_node_id=$4`, objectID, dbtx.HashToken(token), LandingBringing, nodeID).Scan(&read.StoreID, &read.Root, &month, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		err = q.QueryRowContext(ctx, `SELECT p.source_store_id,p.source_root,p.source_month,p.token_expires_at FROM landing_parts p JOIN output_landings l ON l.execution_id=p.execution_id
			WHERE p.part_id=$1 AND p.token_hash=$2 AND l.state=$3 AND p.source_node_id=$4`, objectID, dbtx.HashToken(token), LandingBringing, nodeID).Scan(&read.StoreID, &read.Root, &month, &expires)
	}
	read.Month = month.String
	return read, expires, err
}

func recordLandingTx(ctx context.Context, tx *sql.Tx, made FetchMade) error {
	var executionID, reason, state, executorID, objectID, projectID string
	var fromStore, storeID sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT l.execution_id,l.reason,l.state,COALESCE(l.executor_id,''),COALESCE(l.object_id,''),l.from_store_id,l.store_id,e.project_scope_id
		FROM output_landings l JOIN execution_requests e ON e.id=l.execution_id
		WHERE l.run_id=$1 AND l.object_id=$2 AND l.store_id=$3 ORDER BY l.created_at DESC LIMIT 1 FOR UPDATE OF l`, made.RunID, made.ObjectID, made.StoreID).
		Scan(&executionID, &reason, &state, &executorID, &objectID, &fromStore, &storeID, &projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return dbtx.ErrNotFound
	}
	if err != nil {
		return err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	var root, nodeID string
	for _, d := range declared {
		if d.ID == made.StoreID {
			root, nodeID = d.Root, d.Node
		}
	}
	switch {
	case executorID != made.ExecutorID:
		return fmt.Errorf("run %s's output is executor %s's to bring to %s, not %s's", made.RunID, executorID, made.StoreID, made.ExecutorID)
	case root == "" || !machine.IsOutputDir(made.Path, root, made.RunID):
		return fmt.Errorf("run %s's output brought to %s, not <root>/outputs/<run id> under %s", made.RunID, made.Path, root)
	case made.Bytes < 0:
		return fmt.Errorf("run %s's output: impossible size", made.RunID)
	}
	switch state {
	case LandingBringing:
	case LandingPlaced, LandingDone:
		return nil
	default:
		return fmt.Errorf("%w: run %s's landing on %s is %s, no longer bringing", dbtx.ErrNotFound, made.RunID, made.StoreID, state)
	}
	if why := OutputOwnership(declared, nodeID, made.StoreID, root, made.Path, made.RunID); why != "" {
		return fmt.Errorf("output directory of run %s refused: %s", made.RunID, why)
	}
	t := dbtx.Now()
	var existing string
	err = tx.QueryRowContext(ctx, `SELECT state FROM run_outputs WHERE run_id=$1 AND store_id=$2 FOR UPDATE`, made.RunID, made.StoreID).Scan(&existing)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if err := checkMade(recRunOutput, "active"); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO run_outputs(run_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'active',$6,$7,$8)`,
			made.RunID, made.StoreID, made.ExecutorID, root, made.Path, made.Bytes, t, t); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		if err := checkTransition(recRunOutput, existing, "active"); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE run_outputs SET executor_id=$1,root=$2,path=$3,state='active',bytes=$4,missing_at=NULL,updated_at=$5 WHERE run_id=$6 AND store_id=$7`,
			made.ExecutorID, root, made.Path, made.Bytes, t, made.RunID, made.StoreID); err != nil {
			return err
		}
	}
	next := LandingDone
	if reason == landingMove {
		next = LandingPlaced
		if err := checkRowsTransitionTx(ctx, tx, recRunOutput, "run_outputs", "run_id=$1 AND store_id=$2 AND state='active'", "moved", made.RunID, fromStore.String); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE run_outputs SET state='moved',updated_at=$1 WHERE run_id=$2 AND store_id=$3 AND state='active'`, t, made.RunID, fromStore.String); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE output_landings SET state=$1,bytes=$2,token_hash=NULL,token_expires_at=NULL,updated_at=$3 WHERE execution_id=$4`, next, made.Bytes, t, executionID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM landing_parts WHERE execution_id=$1`, executionID); err != nil {
		return err
	}
	return dbtx.AppendEvent(ctx, tx, "output_landed", &projectID, "execution", executionID, nil, map[string]any{
		"run_id": made.RunID, "reason": reason, "object_id": made.ObjectID, "store_id": made.StoreID, "path": made.Path, "bytes": made.Bytes})
}

func moveDropsSourceTx(ctx context.Context, q dbtx.Queryer, objectID string) (bool, error) {
	var placed bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM output_landings l JOIN data_objects d ON d.id=l.object_id
		JOIN run_outputs o ON o.run_id=l.run_id AND o.store_id=d.store_id
		WHERE l.object_id=$1 AND l.state=$2 AND o.state='moved')`, objectID, LandingPlaced).Scan(&placed)
	return placed, err
}

func moveDroppedTx(ctx context.Context, tx *sql.Tx, made PackMade, project *string) error {
	if !made.SourceRemoved {
		return nil
	}
	var sourceID, storeID string
	if err := tx.QueryRowContext(ctx, `SELECT source_id,store_id FROM data_objects WHERE id=$1`, made.ObjectID).Scan(&sourceID, &storeID); err != nil {
		return err
	}
	runID, t := runOfMove(sourceID), dbtx.Now()
	var nodeID string
	var freed int64
	err := tx.QueryRowContext(ctx, `SELECT x.node_id,COALESCE(o.bytes,0) FROM run_outputs o JOIN executors x ON x.id=o.executor_id WHERE o.run_id=$1 AND o.store_id=$2 AND o.state='moved'`, runID, storeID).Scan(&nodeID, &freed)
	switch {
	case err == nil:
		if err = requestTrimTx(ctx, tx, nodeID, freed, t); err != nil {
			return err
		}
	case !errors.Is(err, sql.ErrNoRows):
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE run_outputs SET bytes=0,updated_at=$1 WHERE run_id=$2 AND store_id=$3 AND state='moved'`, t, runID, storeID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE output_landings SET state=$1,updated_at=$2 WHERE object_id=$3 AND state=$4`, LandingDone, t, made.ObjectID, LandingPlaced); err != nil {
		return err
	}
	return dbtx.AppendEvent(ctx, tx, "output_move_done", project, "object", made.ObjectID, nil, map[string]any{"run_id": runID, "store_id": storeID})
}

func LaunchStoreTx(ctx context.Context, q dbtx.Queryer, named sql.NullString, runID, executorID string) (string, error) {
	if named.Valid && named.String != "" {
		return named.String, nil
	}
	declared, err := DeclaredStores(ctx, q)
	if err != nil {
		return "", err
	}
	home, ok, err := RunOutputHomeTx(ctx, q, declared, runID)
	if err != nil || !ok {
		return "", err
	}
	me, err := ExecutorInfoTx(ctx, q, executorID)
	if err != nil {
		return "", err
	}
	for _, d := range declared {
		if d.ID == home.StoreID && d.Class == machine.StoreVolatile && me.Serves(d, executorID) {
			return d.ID, nil
		}
	}
	return "", nil
}

func (s *Store) ReconcileOutputLandings(ctx context.Context) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	if err = retryLandingsTx(ctx, tx, dbtx.Now()); err != nil {
		return err
	}
	if err = OrderCheckpointLandingsTx(ctx, tx, declared); err != nil {
		return err
	}
	t := dbtx.Now()
	type waiting struct{ executionID, projectID, fromRun, node, named, command string }
	var waits []waiting
	err = dbtx.EachRow(ctx, tx, `SELECT l.execution_id,e.project_scope_id,l.from_run_id,l.node_id,COALESCE(e.store_id,''),CASE WHEN l.reason=$2 THEN COALESCE(e.input_checkpoint_command_id,'') ELSE '' END
		FROM output_landings l JOIN execution_requests e ON e.id=l.execution_id WHERE l.state=$1`,
		[]any{LandingWaiting, LandingCheckpoint}, func(rows *sql.Rows) error {
			var w waiting
			if err := rows.Scan(&w.executionID, &w.projectID, &w.fromRun, &w.node, &w.named, &w.command); err != nil {
				return err
			}
			waits = append(waits, w)
			return nil
		})
	if err != nil {
		return err
	}
	fromSnapshots := map[string]bool{}
	waitFor := func(executionID, why string) error {
		_, err := tx.ExecContext(ctx, `UPDATE output_landings SET problem=$1 WHERE execution_id=$2 AND state=$3 AND problem IS DISTINCT FROM $1`, why, executionID, LandingWaiting)
		return err
	}
	for _, w := range waits {
		src, decided, err := checkpointLandingSourceTx(ctx, tx, w.command, w.fromRun)
		if err != nil {
			return err
		}
		if decided {
			fromSnapshots[w.executionID] = true
			switch {
			case src.problem != "":
				if err := failLandingTx(ctx, tx, w.executionID, w.projectID, LandingWaiting, src.problem, nil, t); err != nil {
					return err
				}
				continue
			case src.wait != "":
				if err := waitFor(w.executionID, src.wait); err != nil {
					return err
				}
				continue
			}
		} else {
			err := tx.QueryRowContext(ctx, `SELECT id,COALESCE(pack_bytes,0)+COALESCE(content_bytes,0) FROM data_objects WHERE kind='output' AND source_id=$1 AND state='packed' AND lifecycle='durable' ORDER BY packed_at DESC,id DESC LIMIT 1`, w.fromRun).Scan(&src.objectID, &src.bytes)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
		}
		objectID, bytes := src.objectID, src.bytes
		target, executorID, ok, err := landingStoreTx(ctx, tx, declared, w.node, w.named, objectID, bytes)
		if err != nil {
			return err
		}
		if !ok {
			if err := waitFor(w.executionID, fmt.Sprintf("no usable volatile store on %s has room for it (%.1f GiB)", w.node, float64(bytes)/(1<<30))); err != nil {
				return err
			}
			continue
		}
		if src.chained {
			info, err := ExecutorInfoTx(ctx, tx, executorID)
			if err != nil {
				return err
			}
			if !info.landings {
				if err := waitFor(w.executionID, "the agent on "+w.node+" cannot land a checkpoint's snapshots yet: its run went on after the checkpoint, so its output is not the state to continue from"); err != nil {
					return err
				}
				continue
			}
		}
		if _, err = tx.ExecContext(ctx, `UPDATE output_landings SET object_id=$1,store_id=$2,executor_id=$3,bytes=$4,state=$5,created_at=$6,updated_at=$6,bringing_at=$6,problem=NULL,problem_at=NULL WHERE execution_id=$7 AND state=$8`,
			objectID, target.ID, executorID, bytes, LandingBringing, t, w.executionID, LandingWaiting); err != nil {
			return err
		}
	}
	type live struct {
		executionID, projectID, state, executionState, created, fromRun string
		reason, problem, problemAt                                      string
		kind, executorID, command                                       string
		bytes                                                           int64
		tries                                                           int
	}
	var lives []live
	err = dbtx.EachRow(ctx, tx, `SELECT l.execution_id,e.project_scope_id,l.state,e.state,
		CASE WHEN d.packed_at IS NOT NULL AND d.packed_at::timestamptz>l.created_at::timestamptz THEN d.packed_at ELSE l.created_at END,COALESCE(l.bytes,0),l.from_run_id,
		l.reason,COALESCE(l.problem,''),COALESCE(l.problem_at,''),l.tries,COALESCE(d.kind,''),COALESCE(l.executor_id,''),COALESCE(e.input_checkpoint_command_id,'')
		FROM output_landings l JOIN execution_requests e ON e.id=l.execution_id LEFT JOIN data_objects d ON d.id=l.object_id
		WHERE l.state IN `+landingLive, nil, func(rows *sql.Rows) error {
		var l live
		if err := rows.Scan(&l.executionID, &l.projectID, &l.state, &l.executionState, &l.created, &l.bytes, &l.fromRun, &l.reason, &l.problem, &l.problemAt, &l.tries,
			&l.kind, &l.executorID, &l.command); err != nil {
			return err
		}
		lives = append(lives, l)
		return nil
	})
	if err != nil {
		return err
	}
	for _, l := range lives {
		if l.state == LandingBringing && l.kind == ObjectRunSnapshot && l.executionState == "waiting" {
			lands, err := landsSnapshotsTx(ctx, tx, l.executorID)
			if err != nil {
				return err
			}
			if !lands {
				if err := landingWaitsAgainTx(ctx, tx, l.executionID, l.projectID, "the agent bringing it no longer lands a checkpoint's snapshots", t); err != nil {
					return err
				}
				continue
			}
			src, decided, err := checkpointLandingSourceTx(ctx, tx, l.command, l.fromRun)
			if err != nil {
				return err
			}
			if decided && src.problem != "" {
				if err := failLandingTx(ctx, tx, l.executionID, l.projectID, l.state, src.problem+" (found while it was being brought)", nil, t); err != nil {
					return err
				}
				continue
			}
		}
		problem, retry := "", false
		created, err := time.Parse(time.RFC3339Nano, l.created)
		problemAt, atErr := time.Parse(time.RFC3339Nano, l.problemAt)
		switch {
		case l.executionState != "waiting":
			problem = "its execution is " + l.executionState + ": not brought for it"
		case l.state == LandingBringing && strings.HasPrefix(l.problem, "no room on ") && atErr == nil && time.Since(problemAt) > landingNoRoomMost:
			problem, retry = fmt.Sprintf("%s, for %s", l.problem, dbtx.FormatAbout(landingNoRoomMost)), true
		case err == nil && l.state != LandingWaiting && time.Since(created) > landingDeadline(l.bytes):
			problem, retry = fmt.Sprintf("not brought within %s of when it was ordered", dbtx.FormatAbout(landingDeadline(l.bytes))), true
		case l.state == LandingWaiting && !fromSnapshots[l.executionID]:
			var durable, kept bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM data_objects WHERE kind='output' AND source_id=$1 AND lifecycle='durable' AND state IN('packing','packed') AND dropped_at IS NULL),
				EXISTS(SELECT 1 FROM data_objects WHERE kind='output' AND source_id=$1 AND (lifecycle<>'durable' OR dropped_at IS NOT NULL))`, l.fromRun).Scan(&durable, &kept); err != nil {
				return err
			}
			switch {
			case !durable && kept:
				problem = "the output of run " + l.fromRun + " is not kept durable (temporal or dropped): it cannot be brought"
			case !durable && time.Since(created) > landingWaitMost:
				waited := fmt.Sprintf("the output of run %s is not packed %s after it was ordered", l.fromRun, dbtx.FormatAbout(landingWaitMost))
				if _, err := tx.ExecContext(ctx, `UPDATE output_landings SET problem=$1 WHERE execution_id=$2 AND state=$3 AND problem IS DISTINCT FROM $1`, waited, l.executionID, LandingWaiting); err != nil {
					return err
				}
			}
		}
		if problem == "" {
			continue
		}
		var retryAt any
		switch {
		case retry && l.reason == LandingCheckpoint && l.tries < landingRetries:
			retryAt = time.Now().UTC().Add(landingRetryAfter).Format(time.RFC3339Nano)
		case retry && l.reason == LandingCheckpoint:
			problem = fmt.Sprintf("%s (given up after %d tries)", problem, l.tries+1)
		}
		if err := failLandingTx(ctx, tx, l.executionID, l.projectID, l.state, problem, retryAt, t); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func landsSnapshotsTx(ctx context.Context, q dbtx.Queryer, executorID string) (bool, error) {
	var lands bool
	err := q.QueryRowContext(ctx, `SELECT snapshot_landings FROM executors WHERE id=$1`, executorID).Scan(&lands)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return lands, err
}

func landingWaitsAgainTx(ctx context.Context, tx *sql.Tx, executionID, projectID, why, t string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE output_landings SET state=$1,object_id=NULL,store_id=NULL,executor_id=NULL,bytes=NULL,token_hash=NULL,token_expires_at=NULL,
		source_store_id=NULL,source_root=NULL,source_month=NULL,source_node_id=NULL,bringing_at=NULL,problem=$2,problem_at=NULL,updated_at=$3 WHERE execution_id=$4 AND state=$5`,
		LandingWaiting, why, t, executionID, LandingBringing); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM landing_parts WHERE execution_id=$1`, executionID); err != nil {
		return err
	}
	return dbtx.AppendEvent(ctx, tx, "output_landing_waiting", &projectID, "execution", executionID, nil, map[string]any{"problem": why})
}

func failedNodesSQL(at string) string {
	return `COALESCE((SELECT jsonb_object_agg(f.key,f.value) FROM jsonb_each_text(failed_nodes) f WHERE f.value::timestamptz>` + at + `::text::timestamptz-interval '1 hour'),'{}'::jsonb)||jsonb_build_object(node_id,` + at + `::text)`
}

func failLandingTx(ctx context.Context, tx *sql.Tx, executionID, projectID, state, problem string, retryAt any, t string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE output_landings SET state=$1,problem=$2,token_hash=NULL,token_expires_at=NULL,updated_at=$3,retry_at=$6,failed_nodes=`+failedNodesSQL("$3")+` WHERE execution_id=$4 AND state=$5`,
		LandingFailed, problem, t, executionID, state, retryAt); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM landing_parts WHERE execution_id=$1`, executionID); err != nil {
		return err
	}
	return dbtx.AppendEvent(ctx, tx, "output_landing_failed", &projectID, "execution", executionID, nil, map[string]any{"problem": problem, "state": state})
}

type landingSource struct {
	objectID      string
	bytes         int64
	chained       bool
	wait, problem string
}

func checkpointLandingSourceTx(ctx context.Context, tx *sql.Tx, commandID, fromRun string) (landingSource, bool, error) {
	var out landingSource
	if commandID == "" {
		return out, false, nil
	}
	var kind string
	err := tx.QueryRowContext(ctx, `SELECT kind FROM commands WHERE id=$1`, commandID).Scan(&kind)
	if errors.Is(err, sql.ErrNoRows) || err == nil && kind != "checkpoint" {
		return out, false, nil
	}
	if err != nil {
		return out, false, err
	}
	state, err := checkpointStateTx(ctx, tx, commandID, "checkpoint "+commandID+" of run "+fromRun)
	if err != nil {
		return out, false, err
	}
	switch {
	case state.Head == "" && state.Problem == "":
		ended, err := RunEndedTx(ctx, tx, fromRun)
		if err != nil || ended {
			return out, false, err
		}
		out.wait = state.Wait
		return out, true, nil
	case state.Problem != "":
		out.problem = state.Problem + "; run " + fromRun + " went on after the checkpoint, so its output is not the state to continue from either"
		return out, true, nil
	case state.Wait != "":
		out.wait = state.Wait
		return out, true, nil
	}
	chain, _, err := snapshotChainTx(ctx, tx, state.Head)
	if err != nil {
		return out, false, err
	}
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(pack_bytes,0)+COALESCE(content_bytes,0) FROM data_objects WHERE id=$1`, state.Head).Scan(&out.bytes); err != nil {
		return out, false, err
	}
	for _, p := range chain {
		out.bytes += p.PackBytes + p.ContentBytes
	}
	out.objectID, out.chained = state.Head, true
	return out, true, nil
}

func OrderCheckpointLandingsTx(ctx context.Context, tx *sql.Tx, declared []machine.Store) error {
	type rerun struct{ executionID, projectID, selector, commandID string }
	var reruns []rerun
	err := dbtx.EachRow(ctx, tx, `SELECT e.id,e.project_scope_id,e.executor_selector_json,e.input_checkpoint_command_id FROM execution_requests e
		WHERE e.state='waiting' AND e.input_checkpoint_command_id IS NOT NULL
		AND NOT EXISTS(SELECT 1 FROM output_landings l WHERE l.execution_id=e.id) ORDER BY e.submitted_at,e.id`, nil, func(rows *sql.Rows) error {
		var r rerun
		if err := rows.Scan(&r.executionID, &r.projectID, &r.selector, &r.commandID); err != nil {
			return err
		}
		reruns = append(reruns, r)
		return nil
	})
	if err != nil {
		return err
	}
	t := dbtx.Now()
	for _, r := range reruns {
		runID, err := RunIDTx(ctx, tx, r.executionID)
		if err != nil {
			return err
		}
		var published string
		if err = tx.QueryRowContext(ctx, `SELECT execution_id FROM commands WHERE id=$1`, r.commandID).Scan(&published); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			return err
		}
		fromRun, err := RunIDTx(ctx, tx, published)
		if err != nil {
			return err
		}
		node := selectors.Node(r.selector)
		if fromRun == runID || node == "" {
			continue
		}
		if _, has, err := RunOutputHomeTx(ctx, tx, declared, runID); err != nil || has {
			if err != nil {
				return err
			}
			continue
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO output_landings(execution_id,run_id,reason,from_run_id,node_id,state,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
			r.executionID, runID, LandingCheckpoint, fromRun, node, LandingWaiting, t, t); err != nil {
			return err
		}
		if err = dbtx.AppendEvent(ctx, tx, "output_landing_ordered", &r.projectID, "execution", r.executionID, nil, map[string]any{"run_id": runID, "from_run_id": fromRun, "node": node, "reason": LandingCheckpoint}); err != nil {
			return err
		}
	}
	return nil
}
