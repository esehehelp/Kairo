package data

import (
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

type DropRequest struct {
	Project    string   `json:"project"`
	Objects    []string `json:"objects,omitempty"`
	NamePrefix string   `json:"name_prefix,omitempty"`
	TaskPrefix string   `json:"task_prefix,omitempty"`
	Reason     string   `json:"reason,omitempty"`
	Confirm    bool     `json:"confirm,omitempty"`
}

type DroppedObject struct {
	ObjectID   string `json:"object_id"`
	Kind       string `json:"kind"`
	Name       string `json:"name,omitempty"`
	Task       string `json:"task,omitempty"`
	PackBytes  int64  `json:"pack_bytes"`
	Copies     int    `json:"copies"`
	Placements int    `json:"placements"`
	Dropped    bool   `json:"dropped"`
	Refused    string `json:"refused,omitempty"`
}

var ErrDropRefused = errors.New("data not dropped")

func (s *Store) DropData(ctx context.Context, req DropRequest, actor string) ([]DroppedObject, error) {
	if req.Project == "" || len(req.Objects) == 0 && req.NamePrefix == "" && req.TaskPrefix == "" {
		return nil, fmt.Errorf("%w: a drop names a project and the objects, a name prefix or a task prefix", ErrDropRefused)
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var projectID string
	err = tx.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, req.Project).Scan(&projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: no project %s", ErrDropRefused, req.Project)
	}
	if err != nil {
		return nil, err
	}
	type row struct {
		DroppedObject
		state, lifecycle string
		before, listed   bool
		run              string
		seq              int64
	}
	var rows []row
	named := map[string]bool{}
	err = dbtx.EachRow(ctx, tx, `SELECT d.id,d.kind,COALESCE(d.name,''),COALESCE(t.external_key,''),COALESCE(d.pack_bytes,0),d.state,d.lifecycle,d.dropped_at IS NOT NULL,
		d.manifest IS NOT NULL,(SELECT COUNT(*) FROM object_copies c WHERE c.object_id=d.id),(SELECT COUNT(*) FROM object_placements p WHERE p.object_id=d.id),
		CASE WHEN d.kind='run-snapshot' THEN snapshot_run(d.source_id) ELSE '' END,CASE WHEN d.kind='run-snapshot' THEN COALESCE(snapshot_seq(d.source_id),0) ELSE 0 END
		FROM data_objects d LEFT JOIN execution_requests e ON d.kind='output' AND e.id=d.source_id LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id
		WHERE d.project_scope_id=$1 AND (d.id=ANY($2::text[]) OR d.name=ANY($2::text[]) OR $3<>'' AND starts_with(d.name,$3) OR $4<>'' AND d.kind='output' AND starts_with(t.external_key,$4))
		ORDER BY d.created_at,d.id`, []any{projectID, req.Objects, req.NamePrefix, req.TaskPrefix}, func(r *sql.Rows) error {
		var x row
		if err := r.Scan(&x.ObjectID, &x.Kind, &x.Name, &x.Task, &x.PackBytes, &x.state, &x.lifecycle, &x.before, &x.listed, &x.Copies, &x.Placements, &x.run, &x.seq); err != nil {
			return err
		}
		named[x.ObjectID], named[x.Name] = true, true
		rows = append(rows, x)
		return nil
	})
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, o := range req.Objects {
		if !named[o] {
			missing = append(missing, o)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%w: project %s has no object %s", ErrDropRefused, req.Project, strings.Join(missing, ", "))
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return nil, err
	}
	t := dbtx.Now()
	out := make([]DroppedObject, len(rows))
	dropping := []string{}
	order := make([]int, len(rows))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		x, y := rows[a], rows[b]
		if c := cmp.Compare(x.run, y.run); c != 0 {
			return c
		}
		return cmp.Compare(y.seq, x.seq)
	})
	for _, i := range order {
		x := rows[i]
		o := x.DroppedObject
		switch {
		case x.before:
			o.Dropped = true
		case x.Kind != ObjectImport && x.Kind != ObjectOutput && x.Kind != ObjectRunSnapshot:
			o.Refused = "a " + x.Kind + ", not data a run left or that was imported"
		case x.lifecycle != LifecycleDurable || x.state != "packed":
			o.Refused = x.lifecycle + " data " + x.state + ", not packed durable data"
		case x.Kind == ObjectRunSnapshot:
			why, err := snapshotKeptForTx(ctx, tx, o.ObjectID, dropping)
			if err != nil {
				return nil, err
			}
			o.Refused = why
		}
		if o.Refused == "" && !o.Dropped {
			why, err := PinnedSourceTx(ctx, tx, o.ObjectID)
			if err != nil {
				return nil, err
			}
			if why != "" {
				o.Refused = "in use: " + why
			}
		}
		if o.Refused == "" && !o.Dropped {
			var fetching int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM object_placements WHERE object_id=$1 AND state='fetching'`, o.ObjectID).Scan(&fetching); err != nil {
				return nil, err
			}
			good, err := declaredCopyTx(ctx, tx, declared, o.ObjectID)
			if err != nil {
				return nil, err
			}
			switch {
			case fetching > 0:
				o.Refused = "being brought to a node"
			case !x.listed && !good:
				o.Refused = "no good copy on a durable store as declared to keep its file list from"
			}
		}
		if o.Refused == "" && !o.Dropped && req.Confirm {
			if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET lifecycle='temporal',dropped_at=$1,updated_at=$2 WHERE id=$3 AND dropped_at IS NULL`, t, t, o.ObjectID); err != nil {
				return nil, err
			}
			if err := dbtx.AppendEvent(ctx, tx, "data_dropped", &projectID, "object", o.ObjectID, nil, map[string]any{
				"actor": actor, "reason": req.Reason, "pack_bytes": o.PackBytes, "copies": o.Copies, "placements": o.Placements}); err != nil {
				return nil, err
			}
			o.Dropped = true
		}
		if o.Refused == "" && !x.before {
			dropping = append(dropping, o.ObjectID)
		}
		out[i] = o
	}
	if !req.Confirm {
		return out, nil
	}
	return out, tx.Commit()
}

func snapshotKeptForTx(ctx context.Context, tx *sql.Tx, objectID string, dropping []string) (string, error) {
	var run string
	var seq sql.NullInt64
	var checkpoint, removing bool
	if err := tx.QueryRowContext(ctx, `SELECT snapshot_run(d.source_id),snapshot_seq(d.source_id),
		d.checkpoint_command_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM checkpoint_removals r WHERE r.command_id=d.checkpoint_command_id AND r.state='removed'),
		EXISTS(SELECT 1 FROM checkpoint_removals r WHERE r.command_id=d.checkpoint_command_id AND r.state='removing')
		FROM data_objects d WHERE d.id=$1`, objectID).Scan(&run, &seq, &checkpoint, &removing); err != nil {
		return "", err
	}
	switch {
	case checkpoint && removing:
		return "a checkpoint's run snapshot: its checkpoint is being removed, and is kept if that fails, so a rerun may still start from it", nil
	case checkpoint:
		return "a checkpoint's run snapshot: a rerun from that checkpoint starts from it", nil
	}
	ended, err := RunEndedTx(ctx, tx, run)
	if err != nil {
		return "", err
	}
	if !ended {
		return "a run snapshot of run " + run + ", which has not ended", nil
	}
	var later int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM data_objects WHERE kind='run-snapshot' AND snapshot_run(source_id)=$1 AND snapshot_seq(source_id)>$2
		AND state IN('packing','packed') AND dropped_at IS NULL AND NOT id=ANY(COALESCE($3::text[],'{}'))`, run, seq.Int64, dropping).Scan(&later); err != nil {
		return "", err
	}
	if later > 0 {
		return fmt.Sprintf("%d later run snapshot(s) of run %s build on it", later, run), nil
	}
	return "", nil
}

const sourceWaitsForCopySQL = `(d.source_state='kept' AND (d.kind IN('output','scratch') OR d.kind='import' AND d.delete_source)
	OR d.source_state IN('present','deleting') AND starts_with(COALESCE(d.source_reason,''),'` + ReleasedPrefix + `'))`

const projectRemovedSQL = `EXISTS(SELECT 1 FROM project_removals r WHERE r.project_scope_id=d.project_scope_id)`

const InputGonePrefix = "gone from its path"

const goneImportSQL = `(d.kind='import' AND d.source_state='deleted' AND starts_with(COALESCE(d.source_reason,''),'` + InputGonePrefix + `'))`

func rootKeySQL(e string) string {
	return `(CASE WHEN ` + e + ` ~ '^[A-Za-z]:' THEN lower(rtrim(replace(` + e + `,'\','/'),'/')) ELSE rtrim(replace(` + e + `,'\','/'),'/') END)`
}

var PackOnNodeSQL = `d.pack_path IS NOT NULL AND (d.source_state IN('present','deleting') OR ` + goneImportSQL + `)
	AND EXISTS(SELECT 1 FROM machine_stores m WHERE m.id=d.store_id AND (` + rootKeySQL(`(m.declaration_json::jsonb->>'root')`) + `=` + rootKeySQL(`d.root`) + `
		OR ` + rootKeySQL(`COALESCE(m.declaration_json::jsonb->>'moved_from','')`) + `=` + rootKeySQL(`d.root`) + `))`

func dropShedOrdersTx(ctx context.Context, tx *sql.Tx, s machine.Store) ([]CopyOrder, error) {
	var out []CopyOrder
	err := dbtx.EachRow(ctx, tx, `SELECT c.object_id,c.month,c.root,COALESCE(d.pack_bytes,0),d.manifest IS NULL AND NOT `+projectRemovedSQL+` FROM object_copies c JOIN data_objects d ON d.id=c.object_id
		WHERE c.store_id=$1 AND c.root=$2 AND c.state='verified' AND d.dropped_at IS NOT NULL AND NOT (`+PackOnNodeSQL+`) AND NOT `+sourceWaitsForCopySQL+`
		AND NOT EXISTS(SELECT 1 FROM object_copies r WHERE r.object_id=c.object_id AND r.state='copying' AND (r.source_store_id=c.store_id OR r.source_store_id IS NULL))
		AND NOT EXISTS(SELECT 1 FROM object_placements p WHERE p.object_id=c.object_id AND p.state='fetching' AND p.source_store_id=c.store_id)
		ORDER BY d.dropped_at,c.object_id LIMIT $3`, []any{s.ID, s.Root, shedBatch}, func(rows *sql.Rows) error {
		o := CopyOrder{StoreID: s.ID, Shed: true, Drop: true}
		if err := rows.Scan(&o.ObjectID, &o.Month, &o.Root, &o.PackBytes, &o.SendList); err != nil {
			return err
		}
		out = append(out, o)
		return nil
	})
	return out, err
}

var ErrIdentityRefused = errors.New("file list not kept")

func (s *Store) KeepIdentity(ctx context.Context, executorID, objectID, storeID, list string) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var dropped, kept, wanted bool
	var listSHA string
	var projectID *string
	err = tx.QueryRowContext(ctx, `SELECT d.dropped_at IS NOT NULL,d.manifest IS NOT NULL,d.list_wanted_at IS NOT NULL,COALESCE(d.manifest_sha256,''),d.project_scope_id FROM object_copies c JOIN data_objects d ON d.id=c.object_id
		WHERE c.object_id=$1 AND c.store_id=$2 FOR UPDATE OF d`, objectID, storeID).Scan(&dropped, &kept, &wanted, &listSHA, &projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: no copy of %s on %s", ErrIdentityRefused, objectID, storeID)
	}
	if err != nil {
		return err
	}
	me, err := ExecutorInfoTx(ctx, tx, executorID)
	if err != nil {
		return err
	}
	declared, err := DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	served := false
	for _, d := range declared {
		served = served || d.ID == storeID && d.Class == machine.StoreDurable && me.Serves(d, executorID)
	}
	sum := sha256.Sum256([]byte(list))
	switch {
	case !served:
		return fmt.Errorf("%w: executor %s does not serve durable store %s", ErrIdentityRefused, executorID, storeID)
	case !dropped && !wanted:
		return fmt.Errorf("%w: %s is not dropped, nor its file list asked for", ErrIdentityRefused, objectID)
	case kept:
		return tx.Commit()
	case len(list) > maxManifestBytes:
		return fmt.Errorf("%w: a file list of %d bytes is more than the %d kept", ErrIdentityRefused, len(list), maxManifestBytes)
	case hex.EncodeToString(sum[:]) != listSHA:
		return fmt.Errorf("%w: the file list beside the copy of %s on %s is not the one its pack was made with", ErrIdentityRefused, objectID, storeID)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET manifest=$1,updated_at=$2 WHERE id=$3`, list, dbtx.Now(), objectID); err != nil {
		return err
	}
	if err = dbtx.AppendEvent(ctx, tx, "identity_kept", projectID, "object", objectID, nil, map[string]any{"store_id": storeID, "executor_id": executorID, "manifest_sha256": listSHA}); err != nil {
		return err
	}
	return tx.Commit()
}

func dropEvictionsTx(ctx context.Context, tx *sql.Tx, d machine.Store, executorID string) ([]EvictionOrder, error) {
	var candidates []EvictionOrder
	err := dbtx.EachRow(ctx, tx, `SELECT p.object_id,COALESCE(p.bytes,0) FROM object_placements p JOIN data_objects o ON o.id=p.object_id
		WHERE p.store_id=$1 AND p.root=$2 AND p.executor_id=$3 AND p.state='ready' AND o.dropped_at IS NOT NULL ORDER BY p.object_id`, []any{d.ID, d.Root, executorID}, func(rows *sql.Rows) error {
		o := EvictionOrder{Kind: EvictPlacement, StoreID: d.ID, Root: d.Root}
		if err := rows.Scan(&o.ObjectID, &o.Bytes); err != nil {
			return err
		}
		candidates = append(candidates, o)
		return nil
	})
	if err != nil {
		return nil, err
	}
	t := dbtx.Now()
	var out []EvictionOrder
	for _, o := range candidates {
		pinned, err := PinnedSourceTx(ctx, tx, o.ObjectID)
		if err != nil {
			return nil, err
		}
		if pinned != "" {
			continue
		}
		if err := checkTransition(recPlacement, "ready", "evicting"); err != nil {
			return nil, err
		}
		claim, err := tx.ExecContext(ctx, `UPDATE object_placements SET state='evicting',updated_at=$1 WHERE object_id=$2 AND store_id=$3 AND state='ready'`, t, o.ObjectID, d.ID)
		if err != nil {
			return nil, err
		}
		if n, _ := claim.RowsAffected(); n != 1 {
			continue
		}
		if err = dbtx.AppendEvent(ctx, tx, "eviction_ordered", nil, "object", o.ObjectID, nil, map[string]any{"kind": o.Kind, "store_id": d.ID, "bytes": o.Bytes, "dropped": true}); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, nil
}
