package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

type StoreObservation struct {
	StoreID        string           `json:"store_id"`
	ExecutorID     string           `json:"executor_id"`
	Root           string           `json:"root"`
	Usable         bool             `json:"usable"`
	Problem        string           `json:"problem,omitempty"`
	TotalBytes     *int64           `json:"total_bytes,omitempty"`
	FreeBytes      *int64           `json:"free_bytes,omitempty"`
	Scratch        map[string]int64 `json:"scratch,omitempty"`
	ScratchScanned bool             `json:"scratch_scanned,omitempty"`
	ScanSeconds    float64          `json:"scan_seconds,omitempty"`
	Outputs        map[string]int64 `json:"outputs,omitempty"`
	OutputsScanned bool             `json:"outputs_scanned,omitempty"`
	MovedFrom      string           `json:"moved_from,omitempty"`
	Caches         map[string]int64 `json:"caches,omitempty"`
	CachesScanned  bool             `json:"caches_scanned,omitempty"`
	EngineBytes    int64            `json:"engine_bytes,omitempty"`
	Packs          map[string]int64 `json:"packs,omitempty"`
	PacksScanned   bool             `json:"packs_scanned,omitempty"`

	RootIdentity string `json:"root_identity,omitempty"`
}

const StoreStaleAfter = 15 * time.Minute

const scratchScanMargin = time.Minute

func (s *Store) StoreNode(ctx context.Context, storeID string) (string, error) {
	var nodeID string
	err := s.db.QueryRowContext(ctx, `SELECT node_id FROM machine_stores WHERE id=$1`, storeID).Scan(&nodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", dbtx.ErrNotFound
	}
	return nodeID, err
}

func (s *Store) RecordStoreObservation(ctx context.Context, obs StoreObservation) error {
	_, err := s.ObserveStore(ctx, obs)
	return err
}

func (s *Store) ObserveStore(ctx context.Context, obs StoreObservation) (removable []string, err error) {
	if obs.MovedFrom != "" {
		if err := s.completeStoreMove(ctx, obs); err != nil {
			return nil, err
		}
	}
	tx, err := s.beginUnlockedWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var body string
	err = tx.QueryRowContext(ctx, `SELECT declaration_json FROM machine_stores WHERE id=$1 FOR UPDATE`, obs.StoreID).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, dbtx.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var declared machine.Store
	if err = json.Unmarshal([]byte(body), &declared); err != nil {
		return nil, fmt.Errorf("stored store declaration: %w", err)
	}
	if obs.Root != declared.Root {
		return nil, fmt.Errorf("%w: store %s is declared at %s, not at %s as observed", dbtx.ErrStaleEpoch, obs.StoreID, declared.Root, obs.Root)
	}
	type found struct {
		AttemptID string `json:"attempt_id"`
		Bytes     int64  `json:"bytes"`
	}
	list := make([]found, 0, len(obs.Scratch))
	for attemptID, bytes := range obs.Scratch {
		list = append(list, found{attemptID, bytes})
	}
	seen, err := json.Marshal(list)
	if err != nil {
		return nil, err
	}
	t := dbtx.Now()
	if err := errors.Join(checkTransition(recScratch, "missing", "active"), checkTransition(recScratch, "missing", "kept")); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE attempt_scratch k SET bytes=CASE WHEN r.bytes>=0 THEN r.bytes ELSE k.bytes END,
		state=CASE WHEN k.state<>'missing' THEN k.state WHEN k.settled_at IS NULL THEN 'active' ELSE 'kept' END,
		missing_at=NULL,updated_at=$1
		FROM jsonb_to_recordset(($2)::jsonb) AS r(attempt_id text,bytes bigint)
		WHERE k.attempt_id=r.attempt_id AND k.store_id=$3 AND k.root=$4 AND k.state IN('active','kept','missing','deleting')`, t, string(seen), obs.StoreID, obs.Root); err != nil {
		return nil, err
	}
	if obs.ScratchScanned {
		since := time.Now().UTC().Add(-time.Duration(obs.ScanSeconds*float64(time.Second)) - scratchScanMargin).Format(time.RFC3339Nano)
		if err := checkTransitions(recScratch, []string{"active", "kept"}, "missing"); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE attempt_scratch k SET state='missing',bytes=0,missing_at=$1,updated_at=$2
			WHERE k.store_id=$3 AND k.root=$4 AND k.state IN('active','kept') AND (k.created_at)::timestamptz<($5)::timestamptz
			AND NOT EXISTS(SELECT 1 FROM jsonb_to_recordset(($6)::jsonb) AS r(attempt_id text,bytes bigint) WHERE r.attempt_id=k.attempt_id)`,
			t, t, obs.StoreID, obs.Root, since, string(seen)); err != nil {
			return nil, err
		}
	}
	var unrecorded, active, kept int64
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(r.bytes),0)::bigint FROM jsonb_to_recordset(($1)::jsonb) AS r(attempt_id text,bytes bigint)
		WHERE r.bytes>0 AND NOT EXISTS(SELECT 1 FROM attempt_scratch k WHERE k.attempt_id=r.attempt_id AND k.store_id=$2)`,
		string(seen), obs.StoreID).Scan(&unrecorded); err != nil {
		return nil, err
	}
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(bytes) FILTER (WHERE state IN('active','deleting')),0)::bigint,COALESCE(SUM(bytes) FILTER (WHERE state='kept'),0)::bigint
		FROM attempt_scratch WHERE store_id=$1`, obs.StoreID).Scan(&active, &kept); err != nil {
		return nil, err
	}
	outputs, err := recordOutputsObservedTx(ctx, tx, obs, t)
	if err != nil {
		return nil, err
	}
	if err = recordCachesObservedTx(ctx, tx, obs, t); err != nil {
		return nil, err
	}
	var cache int64
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(bytes),0)::bigint FROM object_placements WHERE store_id=$1 AND state='ready'`, obs.StoreID).Scan(&cache); err != nil {
		return nil, err
	}
	var unusableAt any
	if !obs.Usable {
		unusableAt = t
	}
	var identity any
	if obs.Usable && obs.RootIdentity != "" {
		identity = obs.RootIdentity
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO store_observations(store_id,executor_id,observed_at,usable,problem,total_bytes,free_bytes,scratch_active_bytes,scratch_kept_bytes,scratch_unrecorded_bytes,pinned_bytes,cache_bytes,output_bytes,last_unusable_at,root_identity,engine_bytes)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,0,$12,$11,$13,$14,$15)
		ON CONFLICT(store_id) DO UPDATE SET executor_id=excluded.executor_id,observed_at=excluded.observed_at,usable=excluded.usable,problem=excluded.problem,
		total_bytes=excluded.total_bytes,free_bytes=excluded.free_bytes,scratch_active_bytes=excluded.scratch_active_bytes,scratch_kept_bytes=excluded.scratch_kept_bytes,
		scratch_unrecorded_bytes=excluded.scratch_unrecorded_bytes,pinned_bytes=excluded.pinned_bytes,cache_bytes=excluded.cache_bytes,output_bytes=excluded.output_bytes,
		last_unusable_at=COALESCE(excluded.last_unusable_at,store_observations.last_unusable_at),root_identity=COALESCE(excluded.root_identity,store_observations.root_identity),engine_bytes=excluded.engine_bytes`,
		obs.StoreID, obs.ExecutorID, t, obs.Usable, dbtx.Nullable(obs.Problem), obs.TotalBytes, obs.FreeBytes, active, kept, unrecorded, outputs, cache, unusableAt, identity, max(0, obs.EngineBytes)); err != nil {
		return nil, err
	}
	if obs.Usable {
		if _, err = tx.ExecContext(ctx, `INSERT INTO store_engine_history(store_id,sampled_at,engine_bytes) VALUES($1,$2::timestamptz,$3) ON CONFLICT DO NOTHING`, obs.StoreID, t, max(0, obs.EngineBytes)); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM store_engine_history WHERE store_id=$1 AND sampled_at<$2::timestamptz`, obs.StoreID, time.Now().UTC().Add(-engineHistoryKept).Format(time.RFC3339Nano)); err != nil {
			return nil, err
		}
	}
	if removable, err = recordPacksObservedTx(ctx, tx, obs); err != nil {
		return nil, err
	}
	return removable, tx.Commit()
}

const engineHistoryKept = 2 * growthWindow

func recordOutputsObservedTx(ctx context.Context, tx *sql.Tx, obs StoreObservation, t string) (int64, error) {
	type found struct {
		RunID string `json:"run_id"`
		Bytes int64  `json:"bytes"`
	}
	list := make([]found, 0, len(obs.Outputs))
	for runID, bytes := range obs.Outputs {
		list = append(list, found{runID, bytes})
	}
	seen, err := json.Marshal(list)
	if err != nil {
		return 0, err
	}
	if err := checkTransitions(recRunOutput, []string{"active", "missing"}, "active"); err != nil {
		return 0, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE run_outputs o SET bytes=CASE WHEN r.bytes>=0 THEN r.bytes ELSE o.bytes END,state='active',missing_at=NULL,updated_at=$1
		FROM jsonb_to_recordset(($2)::jsonb) AS r(run_id text,bytes bigint)
		WHERE o.run_id=r.run_id AND o.store_id=$3 AND o.root=$4 AND o.state IN('active','missing')`, t, string(seen), obs.StoreID, obs.Root); err != nil {
		return 0, err
	}
	if obs.OutputsScanned {
		since := time.Now().UTC().Add(-time.Duration(obs.ScanSeconds*float64(time.Second)) - scratchScanMargin).Format(time.RFC3339Nano)
		if err := checkTransition(recRunOutput, "active", "missing"); err != nil {
			return 0, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE run_outputs o SET state='missing',bytes=0,missing_at=$1,updated_at=$2
			WHERE o.store_id=$3 AND o.root=$4 AND o.state='active' AND (o.updated_at)::timestamptz<($5)::timestamptz
			AND NOT EXISTS(SELECT 1 FROM jsonb_to_recordset(($6)::jsonb) AS r(run_id text,bytes bigint) WHERE r.run_id=o.run_id)`,
			t, t, obs.StoreID, obs.Root, since, string(seen)); err != nil {
			return 0, err
		}
	}
	var recorded, unrecorded int64
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(bytes) FILTER (WHERE state='active'),0)::bigint FROM run_outputs WHERE store_id=$1`, obs.StoreID).Scan(&recorded); err != nil {
		return 0, err
	}
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(r.bytes),0)::bigint FROM jsonb_to_recordset(($1)::jsonb) AS r(run_id text,bytes bigint)
		WHERE r.bytes>0 AND NOT EXISTS(SELECT 1 FROM run_outputs o WHERE o.run_id=r.run_id AND o.store_id=$2)`, string(seen), obs.StoreID).Scan(&unrecorded); err != nil {
		return 0, err
	}
	return recorded + unrecorded, nil
}

type KeptScratch struct {
	AttemptID   string  `json:"attempt_id"`
	ExecutionID string  `json:"execution_id"`
	Task        string  `json:"task,omitempty"`
	Path        string  `json:"path"`
	Bytes       *int64  `json:"bytes,omitempty"`
	Reason      *string `json:"reason,omitempty"`
	KeptAt      *string `json:"kept_at,omitempty"`
	MissingAt   *string `json:"missing_at,omitempty"`
}

type StoreStatus struct {
	machine.Store
	State               string        `json:"state"`
	Problem             *string       `json:"problem,omitempty"`
	ObservedAt          *string       `json:"observed_at,omitempty"`
	ObservedBy          *string       `json:"observed_by,omitempty"`
	TotalBytes          *int64        `json:"total_bytes,omitempty"`
	FreeBytes           *int64        `json:"free_bytes,omitempty"`
	ScratchActiveBytes  int64         `json:"scratch_active_bytes"`
	ScratchKeptBytes    int64         `json:"scratch_kept_bytes"`
	PinnedBytes         int64         `json:"pinned_bytes"`
	CacheBytes          int64         `json:"cache_bytes"`
	OutputBytes         int64         `json:"output_bytes"`
	Outputs             int           `json:"outputs"`
	PackBytes           int64         `json:"pack_bytes"`
	Packs               int           `json:"packs"`
	CopyBytes           int64         `json:"copy_bytes"`
	RawBytes            int64         `json:"raw_bytes"`
	Raws                int           `json:"raws"`
	Copies              int           `json:"copies"`
	EngineBytes         int64         `json:"engine_bytes"`
	UnrecordedPacks     int           `json:"unrecorded_packs,omitempty"`
	UnrecordedPackBytes int64         `json:"unrecorded_pack_bytes,omitempty"`
	ExternalBytes       *int64        `json:"external_bytes,omitempty"`
	TemperatureC        *float64      `json:"temperature_c,omitempty"`
	HotSince            *string       `json:"hot_since,omitempty"`
	Kept                []KeptScratch `json:"kept"`
	Missing             []KeptScratch `json:"missing"`
	Damaged             []DamagedCopy `json:"damaged"`
}

func (s *Store) ListStoreStatus(ctx context.Context) ([]StoreStatus, error) {
	tx, err := s.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	out := []StoreStatus{}
	index := map[string]int{}
	add := func(st StoreStatus) int {
		index[st.ID] = len(out)
		out = append(out, st)
		return len(out) - 1
	}
	for _, d := range declared {
		state := "unknown"
		if d.MovedFrom != "" {
			state = "moving"
		}
		add(StoreStatus{Store: d, State: state, Kept: []KeptScratch{}, Missing: []KeptScratch{}, Damaged: []DamagedCopy{}})
	}
	err = dbtx.EachRow(ctx, tx, `SELECT store_id,COALESCE(SUM(bytes) FILTER (WHERE state IN('active','deleting')),0)::bigint,COALESCE(SUM(bytes) FILTER (WHERE state='kept'),0)::bigint
		FROM attempt_scratch GROUP BY store_id`, nil, func(rows *sql.Rows) error {
		var storeID string
		var active, kept int64
		if err := rows.Scan(&storeID, &active, &kept); err != nil {
			return err
		}
		if i, ok := index[storeID]; ok {
			out[i].ScratchActiveBytes, out[i].ScratchKeptBytes = active, kept
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	stamp := time.Now().UTC()
	err = dbtx.EachRow(ctx, tx, `SELECT c.store_id,COUNT(*),COALESCE(SUM(o.pack_bytes),0)::bigint FROM object_copies c JOIN data_objects o ON o.id=c.object_id
		WHERE c.state='verified' GROUP BY c.store_id`, nil, func(rows *sql.Rows) error {
		var storeID string
		var n int
		var bytes int64
		if err := rows.Scan(&storeID, &n, &bytes); err != nil {
			return err
		}
		if i, ok := index[storeID]; ok {
			out[i].Copies, out[i].CopyBytes = n, bytes
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, tx, `SELECT store_id,object_id,COALESCE(path,''),check_problem,checked_at FROM object_copies WHERE check_problem IS NOT NULL ORDER BY store_id,checked_at,object_id`, nil, func(rows *sql.Rows) error {
		var storeID string
		var d DamagedCopy
		if err := rows.Scan(&storeID, &d.ObjectID, &d.Path, &d.Problem, &d.CheckedAt); err != nil {
			return err
		}
		if i, ok := index[storeID]; ok {
			out[i].Damaged = append(out[i].Damaged, d)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, tx, `SELECT store_id,COUNT(*),COALESCE(SUM(bytes),0)::bigint FROM raw_placements GROUP BY store_id`, nil, func(rows *sql.Rows) error {
		var storeID string
		var n int
		var bytes int64
		if err := rows.Scan(&storeID, &n, &bytes); err != nil {
			return err
		}
		if i, ok := index[storeID]; ok {
			out[i].Raws, out[i].RawBytes = n, bytes
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, tx, `SELECT store_id,COUNT(*),COALESCE(SUM(pack_bytes),0)::bigint FROM data_objects WHERE state='packed' AND lifecycle='durable' AND source_state NOT IN('deleted','kept') GROUP BY store_id`, nil, func(rows *sql.Rows) error {
		var storeID string
		var n int
		var bytes int64
		if err := rows.Scan(&storeID, &n, &bytes); err != nil {
			return err
		}
		if i, ok := index[storeID]; ok {
			out[i].Packs, out[i].PackBytes = n, bytes
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, tx, `SELECT store_id,COUNT(*) FROM run_outputs WHERE state='active' GROUP BY store_id`, nil, func(rows *sql.Rows) error {
		var storeID string
		var n int
		if err := rows.Scan(&storeID, &n); err != nil {
			return err
		}
		if i, ok := index[storeID]; ok {
			out[i].Outputs = n
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	emptied := map[string]bool{}
	err = dbtx.EachRow(ctx, tx, `SELECT o.store_id,o.executor_id,o.observed_at,o.usable,o.problem,o.total_bytes,o.free_bytes,o.scratch_unrecorded_bytes,o.pinned_bytes,o.cache_bytes,o.output_bytes,o.engine_bytes,o.packs_unrecorded,o.pack_unrecorded_bytes,
		COALESCE(o.listed_copies=0 AND o.listed_at::timestamptz>m.declared_at::timestamptz,false)
		FROM store_observations o LEFT JOIN machine_stores m ON m.id=o.store_id`, nil, func(rows *sql.Rows) error {
		var storeID, executorID, observedAt string
		var usable, empty bool
		var problem sql.NullString
		var total, free sql.NullInt64
		var unrecorded, pinned, cache, outputs, engine, packBytes int64
		var packs int
		if err := rows.Scan(&storeID, &executorID, &observedAt, &usable, &problem, &total, &free, &unrecorded, &pinned, &cache, &outputs, &engine, &packs, &packBytes, &empty); err != nil {
			return err
		}
		i, ok := index[storeID]
		if !ok {
			return nil
		}
		emptied[storeID] = empty
		st := &out[i]
		st.ObservedAt, st.ObservedBy = &observedAt, &executorID
		if problem.Valid {
			st.Problem = &problem.String
		}
		if total.Valid {
			st.TotalBytes = &total.Int64
		}
		if free.Valid {
			st.FreeBytes = &free.Int64
		}
		st.ScratchKeptBytes += unrecorded
		st.PinnedBytes, st.CacheBytes, st.OutputBytes, st.EngineBytes = pinned, cache, outputs, engine
		st.UnrecordedPacks, st.UnrecordedPackBytes = packs, packBytes
		if total.Valid && free.Valid {
			external := max(0, total.Int64-free.Int64-st.ScratchActiveBytes-st.ScratchKeptBytes-pinned-cache-outputs-st.PackBytes-st.CopyBytes-st.RawBytes-engine-packBytes)
			st.ExternalBytes = &external
		}
		switch at, parseErr := time.Parse(time.RFC3339Nano, observedAt); {
		case !usable:
			st.State = "unusable"
		case parseErr != nil || stamp.Sub(at) > StoreStaleAfter:
			st.State = "stale"
		default:
			st.State = "ready"
		}
		if st.MovedFrom != "" {
			st.State = "moving"
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = dbtx.EachRow(ctx, tx, `SELECT k.store_id,k.state,k.attempt_id,a.execution_id,k.path,k.bytes,k.reason,k.settled_at,k.missing_at,
		COALESCE(p.external_key||'/'||q.external_key||'/'||t.external_key,'')
		FROM attempt_scratch k JOIN attempts a ON a.id=k.attempt_id JOIN execution_requests e ON e.id=a.execution_id
		LEFT JOIN coordination_scopes p ON p.id=e.project_scope_id LEFT JOIN coordination_scopes q ON q.id=e.queue_scope_id LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id
		WHERE k.state IN('kept','missing') ORDER BY k.store_id,COALESCE(k.missing_at,k.settled_at),k.attempt_id`, nil, func(rows *sql.Rows) error {
		var storeID, state string
		var k KeptScratch
		var bytes sql.NullInt64
		var reason, keptAt, missingAt sql.NullString
		if err := rows.Scan(&storeID, &state, &k.AttemptID, &k.ExecutionID, &k.Path, &bytes, &reason, &keptAt, &missingAt, &k.Task); err != nil {
			return err
		}
		if bytes.Valid {
			k.Bytes = &bytes.Int64
		}
		if reason.Valid {
			k.Reason = &reason.String
		}
		if keptAt.Valid {
			k.KeptAt = &keptAt.String
		}
		if missingAt.Valid {
			k.MissingAt = &missingAt.String
		}
		i, ok := index[storeID]
		if !ok {
			i = add(StoreStatus{Store: machine.Store{ID: storeID}, State: "undeclared", Kept: []KeptScratch{}, Missing: []KeptScratch{}, Damaged: []DamagedCopy{}})
		}
		if state == "missing" {
			out[i].Missing = append(out[i].Missing, k)
		} else {
			out[i].Kept = append(out[i].Kept, k)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	type diskKey struct{ node, filesystem string }
	type diskTemp struct {
		c        *float64
		hotSince *string
	}
	temps := map[diskKey]diskTemp{}
	err = dbtx.EachRow(ctx, tx, `SELECT r.node_id,r.stable_identity,o.temperature_c,r.hot_since FROM resource_instances r
		JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=r.id ORDER BY id DESC LIMIT 1)
		WHERE r.kind='disk'`, nil, func(rows *sql.Rows) error {
		var k diskKey
		var d diskTemp
		if err := rows.Scan(&k.node, &k.filesystem, &d.c, &d.hotSince); err != nil {
			return err
		}
		temps[k] = d
		return nil
	})
	if err != nil {
		return nil, err
	}
	for i := range out {
		if d, ok := temps[diskKey{out[i].Node, out[i].Filesystem}]; ok {
			out[i].TemperatureC, out[i].HotSince = d.c, d.hotSince
		}
	}
	for i := range out {
		if out[i].Drain && out[i].State == "ready" {
			out[i].State = "draining"
			switch {
			case out[i].Copies == 0 && out[i].Class == machine.StoreDurable && !emptied[out[i].ID]:
				why := "no copy is recorded there; drained once an inventory of its directory since the drain was declared finds none"
				out[i].Problem = &why
			case out[i].Copies == 0:
				out[i].State = "drained"
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if (out[i].State == "undeclared") != (out[j].State == "undeclared") {
			return out[j].State == "undeclared"
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func recordPacksObservedTx(ctx context.Context, tx *sql.Tx, obs StoreObservation) ([]string, error) {
	if !obs.PacksScanned {
		return nil, nil
	}
	type found struct {
		ObjectID string `json:"object_id"`
		Bytes    int64  `json:"bytes"`
	}
	list := make([]found, 0, len(obs.Packs))
	for id, bytes := range obs.Packs {
		list = append(list, found{id, bytes})
	}
	seen, err := json.Marshal(list)
	if err != nil {
		return nil, err
	}
	var removable []string
	var count int
	var bytes int64
	err = dbtx.EachRow(ctx, tx, `SELECT r.object_id,GREATEST(r.bytes,0),
		EXISTS(SELECT 1 FROM data_objects d WHERE d.id=r.object_id AND d.store_id=$2 AND (d.state='packing' OR d.transfer_state IS NOT NULL
			OR d.pack_path IS NOT NULL AND (d.source_state IN('present','deleting') OR `+goneImportSQL+` OR `+sourceWaitsForCopySQL+`)
			OR EXISTS(SELECT 1 FROM object_copies c WHERE c.object_id=d.id AND c.state='copying' AND (c.source_store_id=$2 OR c.source_store_id IS NULL))
			OR EXISTS(SELECT 1 FROM object_placements p WHERE p.object_id=d.id AND p.state='fetching' AND p.source_store_id=$2)
			OR EXISTS(SELECT 1 FROM output_landings l WHERE l.object_id=d.id AND l.state IN `+landingLive+` AND l.source_store_id=$2))),
		EXISTS(SELECT 1 FROM data_objects d WHERE d.id=r.object_id AND d.store_id=$2 AND d.state='packed' AND d.transfer_state IS NULL
			AND (d.source_state IN('deleted','evicted') OR d.source_state='kept' AND NOT `+sourceWaitsForCopySQL+`))
		FROM jsonb_to_recordset(($1)::jsonb) AS r(object_id text,bytes bigint) ORDER BY r.object_id`, []any{string(seen), obs.StoreID}, func(rows *sql.Rows) error {
		var id string
		var size int64
		var needed, done bool
		if err := rows.Scan(&id, &size, &needed, &done); err != nil {
			return err
		}
		if needed {
			return nil
		}
		count++
		bytes += size
		if done {
			removable = append(removable, id)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE store_observations SET packs_unrecorded=$1,pack_unrecorded_bytes=$2 WHERE store_id=$3`, count, bytes, obs.StoreID); err != nil {
		return nil, err
	}
	return removable, nil
}
