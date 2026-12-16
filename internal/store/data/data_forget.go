package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"kairo/internal/store/dbtx"
)

type ForgetRequest struct {
	Store   string `json:"store"`
	Confirm bool   `json:"confirm,omitempty"`
}

type ForgottenObject struct {
	ObjectID  string `json:"object_id"`
	Kind      string `json:"kind"`
	Lifecycle string `json:"lifecycle"`
	StoreID   string `json:"store_id"`
	Bytes     int64  `json:"bytes"`
	State     string `json:"state"`
	NewState  string `json:"new_state"`
	Source    string `json:"source_state"`
	NewSource string `json:"new_source_state"`
	Transfer  string `json:"transfer_state,omitempty"`
	Lost      bool   `json:"lost,omitempty"`
	Note      string `json:"note,omitempty"`
}

type ForgottenRecords struct {
	Record string `json:"record"`
	Change string `json:"change"`
	Count  int64  `json:"count"`
}

type ForgetResult struct {
	Store     string             `json:"store"`
	Nodes     []string           `json:"nodes"`
	Objects   []ForgottenObject  `json:"objects"`
	Records   []ForgottenRecords `json:"records"`
	Forgotten bool               `json:"forgotten"`
}

var ErrForgetRefused = errors.New("store not forgotten")

const ForgottenPrefix = "forgotten by "

const forgetExecutorsSQL = `SELECT executor_id FROM data_objects WHERE store_id=$1
	UNION SELECT executor_id FROM run_outputs WHERE store_id=$1
	UNION SELECT executor_id FROM attempt_scratch WHERE store_id=$1
	UNION SELECT executor_id FROM object_copies WHERE store_id=$1
	UNION SELECT executor_id FROM object_placements WHERE store_id=$1
	UNION SELECT executor_id FROM raw_placements WHERE store_id=$1
	UNION SELECT executor_id FROM project_caches WHERE store_id=$1
	UNION SELECT executor_id FROM output_landings WHERE store_id=$1 AND executor_id IS NOT NULL
	UNION SELECT executor_id FROM checkpoint_removals WHERE store_id=$1`

func StoreHasRecordsTx(ctx context.Context, q dbtx.Queryer, storeID string) (bool, error) {
	var held bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS(`+forgetExecutorsSQL+`) OR EXISTS(SELECT 1 FROM output_landings WHERE store_id=$1)`, storeID).Scan(&held)
	return held, err
}

func (s *Store) ForgetStore(ctx context.Context, req ForgetRequest, actor string) (ForgetResult, error) {
	out := ForgetResult{Store: req.Store, Nodes: []string{}, Objects: []ForgottenObject{}, Records: []ForgottenRecords{}}
	if req.Store == "" {
		return out, fmt.Errorf("%w: name the store", ErrForgetRefused)
	}
	if actor == "" {
		actor = "an operator"
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return out, err
	}
	for _, d := range declared {
		if d.ID == req.Store {
			return out, fmt.Errorf("%w: store %s is declared (on node %s): what is on a declared store is its executor's to settle", ErrForgetRefused, d.ID, d.Node)
		}
	}
	var executors int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM (`+forgetExecutorsSQL+`) e`, req.Store).Scan(&executors); err != nil {
		return out, err
	}
	var landings bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM output_landings WHERE store_id=$1)`, req.Store).Scan(&landings); err != nil {
		return out, err
	}
	if executors == 0 && !landings {
		return out, fmt.Errorf("%w: no record names store %s", ErrForgetRefused, req.Store)
	}
	err = dbtx.EachRow(ctx, tx, `SELECT node_id FROM executors WHERE id IN(`+forgetExecutorsSQL+`)
		UNION SELECT node_id FROM output_landings WHERE store_id=$1 ORDER BY 1`, []any{req.Store}, func(rows *sql.Rows) error {
		var node string
		if err := rows.Scan(&node); err != nil {
			return err
		}
		out.Nodes = append(out.Nodes, node)
		return nil
	})
	if err != nil {
		return out, err
	}
	var enabled []string
	err = dbtx.EachRow(ctx, tx, `SELECT node_id,id FROM executors WHERE node_id=ANY($1::text[]) AND enabled ORDER BY node_id,id`, []any{out.Nodes}, func(rows *sql.Rows) error {
		var node, executor string
		if err := rows.Scan(&node, &executor); err != nil {
			return err
		}
		enabled = append(enabled, executor+" on "+node)
		return nil
	})
	if err != nil {
		return out, err
	}
	if len(enabled) > 0 {
		return out, fmt.Errorf("%w: an enabled executor is on a node with data on store %s (%s): it is handed what is on the store, or the store is declared again (kairo data release lets go of kept sources)",
			ErrForgetRefused, req.Store, strings.Join(enabled, ", "))
	}
	var leased int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(DISTINCT l.id) FROM leases l JOIN execution_requests e ON e.id=l.execution_id
		WHERE l.state IN('reserved','prepared','active','releasing','revocation_requested','stale')
		AND (e.store_id=$1 OR l.store_id=$1 OR EXISTS(SELECT 1 FROM attempts a JOIN attempt_scratch k ON k.attempt_id=a.id WHERE a.execution_id=e.id AND k.store_id=$1))`, req.Store).Scan(&leased); err != nil {
		return out, err
	}
	if leased > 0 {
		return out, fmt.Errorf("%w: %d execution(s) using store %s hold a lease (running, starting, or lost and not reconciled)", ErrForgetRefused, leased, req.Store)
	}

	reason := fmt.Sprintf(ForgottenPrefix+"%s: store %s is not declared, and no executor of %s is enabled", actor, req.Store, strings.Join(out.Nodes, ", "))
	t := dbtx.Now()
	type row struct {
		ForgottenObject
		deleteSource bool
		sourceReason string
		transfer     sql.NullString
		projectID    sql.NullString
	}
	var rows []row
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.kind,d.lifecycle,d.store_id,COALESCE(d.content_bytes,0),d.state,d.source_state,d.transfer_state,d.delete_source,COALESCE(d.source_reason,''),d.project_scope_id
		FROM data_objects d WHERE d.store_id=$1 OR d.id IN(SELECT object_id FROM object_copies WHERE store_id=$1) OR d.id IN(SELECT object_id FROM object_placements WHERE store_id=$1)
		ORDER BY d.created_at,d.id FOR UPDATE OF d`, []any{req.Store}, func(r *sql.Rows) error {
		var x row
		if err := r.Scan(&x.ObjectID, &x.Kind, &x.Lifecycle, &x.StoreID, &x.Bytes, &x.State, &x.Source, &x.transfer, &x.deleteSource, &x.sourceReason, &x.projectID); err != nil {
			return err
		}
		rows = append(rows, x)
		return nil
	})
	if err != nil {
		return out, err
	}

	count := func(record, change string, result sql.Result) {
		if n, _ := result.RowsAffected(); n > 0 {
			out.Records = append(out.Records, ForgottenRecords{Record: record, Change: change, Count: n})
		}
	}
	if err := checkRowsTransitionTx(ctx, tx, recCopy, "object_copies", "store_id=$1", noRecord, req.Store); err != nil {
		return out, err
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM object_copies WHERE store_id=$1`, req.Store)
	if err != nil {
		return out, err
	}
	count("copy", "dropped", result)
	const copyingFrom = `state='copying' AND (source_store_id=$1 OR source_store_id IS NULL AND object_id IN(SELECT id FROM data_objects WHERE store_id=$1))`
	if err := checkRowsTransitionTx(ctx, tx, recCopy, "object_copies", copyingFrom, noRecord, req.Store); err != nil {
		return out, err
	}
	if result, err = tx.ExecContext(ctx, `DELETE FROM object_copies WHERE `+copyingFrom, req.Store); err != nil {
		return out, err
	}
	count("copy made from it", "dropped", result)
	const placed = `(store_id=$1 OR state='fetching' AND source_store_id=$1)`
	if _, err := tx.ExecContext(ctx, `DELETE FROM placement_parts pp WHERE EXISTS(SELECT 1 FROM object_placements p WHERE p.object_id=pp.object_id AND p.store_id=pp.store_id AND `+placed+`)`, req.Store); err != nil {
		return out, err
	}
	if err := checkRowsTransitionTx(ctx, tx, recPlacement, "object_placements", "store_id=$1", noRecord, req.Store); err != nil {
		return out, err
	}
	if result, err = tx.ExecContext(ctx, `DELETE FROM object_placements WHERE store_id=$1`, req.Store); err != nil {
		return out, err
	}
	count("placement", "dropped", result)
	if err := checkTransition(recPlacement, "fetching", noRecord); err != nil {
		return out, err
	}
	if result, err = tx.ExecContext(ctx, `DELETE FROM object_placements WHERE state='fetching' AND source_store_id=$1`, req.Store); err != nil {
		return out, err
	}
	count("fetch from it", "dropped", result)

	var pending []string
	for _, x := range rows {
		o := x.ForgottenObject
		o.NewState, o.NewSource = o.State, o.Source
		var walk []string
		marked := false
		if o.StoreID == req.Store {
			owner := o.Kind == ObjectImport && !x.deleteSource
			switch {
			case o.State == "packing":
				o.NewState, o.NewSource = "abandoned", SourceDeleted
				if owner {
					o.NewSource = SourceKept
				}
				walk = []string{o.Source, o.NewSource}
			case o.State != "packed" || o.Source == SourceDeleted || o.Source == SourceEvicted:
			case o.Source == SourceEvicting:
				o.NewSource = SourceEvicted
				walk = []string{SourceEvicting, SourceEvicted}
			case owner:
				o.NewSource = SourceKept
				walk = []string{o.Source, SourceKept}
			case o.Lifecycle == LifecycleTemporal && o.Source == SourcePresent:
				o.NewSource = SourceEvicted
				walk = []string{SourcePresent, SourceEvicting, SourceEvicted}
			default:
				o.NewSource = SourceDeleted
				walk = []string{o.Source, SourceDeleted}
			}
			if owner && o.NewSource == SourceKept {
				o.Note = "an import's directory is its owner's: left as it is"
				marked = !strings.HasPrefix(x.sourceReason, ForgottenPrefix)
			}
			if x.transfer.Valid {
				o.Transfer = x.transfer.String
			}
		}
		if err := checkTransition(recObject, o.State, o.NewState); err != nil {
			return out, err
		}
		for i := 1; i < len(walk); i++ {
			if err := checkTransition(recSource, walk[i-1], walk[i]); err != nil {
				return out, err
			}
		}
		if o.Transfer != "" {
			if err := checkTransition(recTransfer, o.Transfer, noRecord); err != nil {
				return out, err
			}
		}
		if o.NewState != o.State || o.NewSource != o.Source || marked {
			if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET state=$1,source_state=$2,source_reason=$3,source_deleted_at=CASE WHEN $2 IN('deleted','evicted') THEN $4 ELSE source_deleted_at END,
				pack_problem=CASE WHEN $1='abandoned' THEN NULL ELSE pack_problem END,pack_problem_at=CASE WHEN $1='abandoned' THEN NULL ELSE pack_problem_at END,updated_at=$4 WHERE id=$5`,
				o.NewState, o.NewSource, reason, t, o.ObjectID); err != nil {
				return out, err
			}
		}
		if o.Transfer != "" {
			if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET transfer_state=NULL,pack_path=NULL,pack_bytes=0,pack_sha256=NULL,updated_at=$1 WHERE id=$2`, t, o.ObjectID); err != nil {
				return out, err
			}
		}
		var deleting bool
		if err := tx.QueryRowContext(ctx, `SELECT d.lifecycle='durable' AND d.dropped_at IS NULL AND d.state='packed' AND NOT (d.kind='output' AND COALESCE(d.files,-1)=0)
			AND NOT EXISTS(SELECT 1 FROM object_copies c WHERE c.object_id=d.id AND c.state='verified')
			AND NOT EXISTS(SELECT 1 FROM object_placements p WHERE p.object_id=d.id AND p.state='ready')
			AND NOT (d.store_id<>$2 AND (d.source_state='present' OR d.source_state='kept' AND (d.kind IN('output','scratch') OR d.kind='import' AND d.delete_source
				OR NOT starts_with(COALESCE(d.source_reason,''),$3) OR EXISTS(SELECT 1 FROM machine_stores m WHERE m.id=d.store_id)))),
			EXISTS(SELECT 1 FROM object_placements p WHERE p.object_id=d.id AND p.state='evicting') OR d.store_id<>$2 AND d.source_state='deleting'
			FROM data_objects d WHERE d.id=$1`, o.ObjectID, req.Store, ForgottenPrefix).Scan(&o.Lost, &deleting); err != nil {
			return out, err
		}
		if o.Lost && deleting {
			pending = append(pending, o.ObjectID)
			continue
		}
		if o.Lost {
			if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET lifecycle='temporal',dropped_at=$1,updated_at=$1 WHERE id=$2`, t, o.ObjectID); err != nil {
				return out, err
			}
			if o.Note == "" {
				o.Note = "no copy is left anywhere: dropped, made again when read if a regenerable task makes it"
			}
		}
		if o.NewState == o.State && o.NewSource == o.Source && o.Transfer == "" && !o.Lost && !marked {
			continue
		}
		var project *string
		if x.projectID.Valid {
			project = &x.projectID.String
		}
		if err := dbtx.AppendEvent(ctx, tx, "data_forgotten", project, "object", o.ObjectID, nil, map[string]any{
			"store_id": req.Store, "actor": actor, "reason": reason, "state": o.State, "new_state": o.NewState,
			"source_state": o.Source, "new_source_state": o.NewSource, "transfer_state": o.Transfer, "lost": o.Lost}); err != nil {
			return out, err
		}
		out.Objects = append(out.Objects, o)
	}

	if len(pending) > 0 {
		return out, fmt.Errorf("%w: the last copy of %d object(s) is being deleted or evicted elsewhere (%s): store %s is forgotten once that has settled",
			ErrForgetRefused, len(pending), strings.Join(pending, ", "), req.Store)
	}

	const outputsLeft = `store_id=$1 AND state IN('active','missing')`
	if err := checkRowsTransitionTx(ctx, tx, recRunOutput, "run_outputs", outputsLeft, "deleted", req.Store); err != nil {
		return out, err
	}
	if result, err = tx.ExecContext(ctx, `UPDATE run_outputs SET state='deleted',bytes=0,updated_at=$2 WHERE `+outputsLeft, req.Store, t); err != nil {
		return out, err
	}
	count("run output", "deleted", result)
	if err := errors.Join(checkTransition(recScratch, "active", "missing"), checkTransition(recScratch, "missing", "deleted")); err != nil {
		return out, err
	}
	if err := checkRowsTransitionTx(ctx, tx, recScratch, "attempt_scratch", "store_id=$1 AND state IN('missing','deleting','kept')", "deleted", req.Store); err != nil {
		return out, err
	}
	if result, err = tx.ExecContext(ctx, `UPDATE attempt_scratch SET state='deleted',bytes=0,reason=CASE WHEN COALESCE(reason,'')='' THEN $3 ELSE reason||'; '||$3 END,
		settled_at=COALESCE(settled_at,$2),missing_at=NULL,updated_at=$2 WHERE store_id=$1 AND state IN('active','missing','deleting','kept')`, req.Store, t, reason); err != nil {
		return out, err
	}
	count("scratch", "deleted", result)
	if result, err = tx.ExecContext(ctx, `UPDATE output_landings SET state=$2,problem=$3,token_hash=NULL,token_expires_at=NULL,retry_at=NULL,updated_at=$4,failed_nodes=`+failedNodesSQL("$4")+` WHERE store_id=$1 AND state IN `+landingLive,
		req.Store, LandingFailed, reason, t); err != nil {
		return out, err
	}
	count("output landing", "failed", result)
	if result, err = tx.ExecContext(ctx, `DELETE FROM raw_placements WHERE store_id=$1`, req.Store); err != nil {
		return out, err
	}
	count("raw file", "dropped", result)
	if result, err = tx.ExecContext(ctx, `DELETE FROM project_caches WHERE store_id=$1`, req.Store); err != nil {
		return out, err
	}
	count("project cache", "dropped", result)
	if err := checkTransition(recRemoval, RemovalRemoving, RemovalKept); err != nil {
		return out, err
	}
	if result, err = tx.ExecContext(ctx, `UPDATE checkpoint_removals SET state=$2,problem=$3,updated_at=$4 WHERE store_id=$1 AND state=$5`, req.Store, RemovalKept, reason, t, RemovalRemoving); err != nil {
		return out, err
	}
	count("checkpoint removal", "kept", result)

	if len(out.Objects) == 0 && len(out.Records) == 0 {
		return out, nil
	}
	lost := 0
	for _, o := range out.Objects {
		if o.Lost {
			lost++
		}
	}
	if err := dbtx.AppendEvent(ctx, tx, "store_forgotten", nil, "store", req.Store, nil, map[string]any{
		"actor": actor, "reason": reason, "nodes": out.Nodes, "objects": len(out.Objects), "lost": lost, "records": out.Records}); err != nil {
		return out, err
	}
	if !req.Confirm {
		return out, nil
	}
	out.Forgotten = true
	return out, tx.Commit()
}
