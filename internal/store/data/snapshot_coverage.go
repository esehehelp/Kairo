package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

const coverageBatch = 50

const laterSnapshotsChecked = 32

func keptCheckpoint(object string) string {
	return object + `.checkpoint_command_id IS NOT NULL
		AND NOT EXISTS(SELECT 1 FROM checkpoint_removals r WHERE r.command_id=` + object + `.checkpoint_command_id AND r.state IN('removing','removed'))`
}

func snapshotWall(run, seq string) string {
	return `(SELECT MIN(CASE WHEN w.source_id ~ '~[0-9]+$' THEN split_part(w.source_id,'~',2)::bigint END) FROM data_objects w
		WHERE w.kind='run-snapshot' AND w.source_id ~ '~[0-9]+$' AND split_part(w.source_id,'~',1)=` + run + `
		AND (CASE WHEN w.source_id ~ '~[0-9]+$' THEN split_part(w.source_id,'~',2)::bigint END)>=` + seq + `
		AND ` + keptCheckpoint("w") + `)`
}

const noWall = "9223372036854775807"

type CoverCheck struct {
	OutputID             string          `json:"output_id"`
	OutputMonth          string          `json:"output_month"`
	ManifestSHA256       string          `json:"manifest_sha256,omitempty"`
	OutputManifestSHA256 string          `json:"output_manifest_sha256,omitempty"`
	Dropped              []string        `json:"dropped,omitempty"`
	Later                []LaterSnapshot `json:"later,omitempty"`
}

type LaterSnapshot struct {
	ObjectID       string `json:"object_id"`
	Month          string `json:"month"`
	ManifestSHA256 string `json:"manifest_sha256"`
}

func coverageOrdersTx(ctx context.Context, tx *sql.Tx, me executorInfo, executorID string, declared []machine.Store) ([]CopyOrder, error) {
	var ids, roots []string
	for _, d := range declared {
		if d.Class == machine.StoreDurable && d.MovedFrom == "" && me.Serves(d, executorID) {
			ids, roots = append(ids, d.ID), append(roots, d.Root)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	var out []CopyOrder
	type sourced struct {
		order       CopyOrder
		run, source string
		seq         int64
	}
	var covering []sourced
	err := dbtx.EachRow(ctx, tx, `SELECT DISTINCT ON (s.id) s.id,cs.store_id,cs.root,cs.month,o.id,co.month,COALESCE(s.manifest_sha256,''),COALESCE(o.manifest_sha256,''),split_part(s.source_id,'~',1),s.store_id FROM data_objects s
		JOIN object_copies cs ON cs.object_id=s.id AND cs.state='verified' AND cs.check_problem IS NULL
		JOIN unnest($1::text[],$2::text[]) AS st(store_id,root) ON st.store_id=cs.store_id AND st.root=cs.root
		JOIN data_objects o ON o.kind='output' AND o.source_id=split_part(s.source_id,'~',1) AND o.state='packed' AND o.lifecycle='durable' AND o.dropped_at IS NULL
		JOIN object_copies co ON co.object_id=o.id AND co.store_id=cs.store_id AND co.root=cs.root AND co.state='verified' AND co.check_problem IS NULL
		WHERE s.kind='run-snapshot' AND s.state='packed' AND s.lifecycle='durable' AND s.dropped_at IS NULL AND s.coverage_checked_at IS NULL
		AND `+snapshotWall("split_part(s.source_id,'~',1)", "(CASE WHEN s.source_id ~ '~[0-9]+$' THEN split_part(s.source_id,'~',2)::bigint END)")+` IS NULL
		ORDER BY s.id,o.packed_at DESC LIMIT $3`, []any{ids, roots, coverageBatch}, func(rows *sql.Rows) error {
		x := sourced{order: CopyOrder{CoveredBy: &CoverCheck{}}}
		o := &x.order
		if err := rows.Scan(&o.ObjectID, &o.StoreID, &o.Root, &o.Month, &o.CoveredBy.OutputID, &o.CoveredBy.OutputMonth, &o.CoveredBy.ManifestSHA256, &o.CoveredBy.OutputManifestSHA256, &x.run, &x.source); err != nil {
			return err
		}
		covering = append(covering, x)
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, x := range covering {
		if x.order.CoveredBy.Dropped, err = RemovedCheckpointFilesTx(ctx, tx, x.run, x.source); err != nil {
			return nil, err
		}
		out = append(out, x.order)
	}
	var superseding []sourced
	err = dbtx.EachRow(ctx, tx, `SELECT DISTINCT ON (s.id) s.id,cs.store_id,cs.root,cs.month,COALESCE(s.manifest_sha256,''),split_part(s.source_id,'~',1),s.store_id,split_part(s.source_id,'~',2)::bigint FROM data_objects s
		JOIN object_copies cs ON cs.object_id=s.id AND cs.state='verified' AND cs.check_problem IS NULL
		JOIN unnest($1::text[],$2::text[]) AS st(store_id,root) ON st.store_id=cs.store_id AND st.root=cs.root
		WHERE s.kind='run-snapshot' AND s.state='packed' AND s.lifecycle='durable' AND s.dropped_at IS NULL AND s.source_id ~ '~[0-9]+$'
		AND EXISTS(SELECT 1 FROM checkpoint_removals r WHERE r.run_id=split_part(s.source_id,'~',1) AND r.store_id=s.store_id AND r.state='removed'
			AND (s.supersession_checked_at IS NULL OR r.updated_at::timestamptz>s.supersession_checked_at::timestamptz))
		ORDER BY s.id LIMIT $3`, []any{ids, roots, coverageBatch}, func(rows *sql.Rows) error {
		x := sourced{order: CopyOrder{CoveredBy: &CoverCheck{}}}
		o := &x.order
		if err := rows.Scan(&o.ObjectID, &o.StoreID, &o.Root, &o.Month, &o.CoveredBy.ManifestSHA256, &x.run, &x.source, &x.seq); err != nil {
			return err
		}
		superseding = append(superseding, x)
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, x := range superseding {
		o := x.order
		if o.CoveredBy.Dropped, err = RemovedCheckpointFilesTx(ctx, tx, x.run, x.source); err != nil {
			return nil, err
		}
		if o.CoveredBy.Later, err = laterSnapshotsTx(ctx, tx, x.run, x.source, o.StoreID, o.Root, x.seq); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, nil
}

func laterSnapshotsTx(ctx context.Context, q dbtx.Queryer, run, source, storeID, root string, seq int64) ([]LaterSnapshot, error) {
	later := []LaterSnapshot{}
	err := dbtx.EachRow(ctx, q, `SELECT l.id,c.month,COALESCE(l.manifest_sha256,'') FROM data_objects l
		JOIN object_copies c ON c.object_id=l.id AND c.store_id=$3 AND c.root=$4 AND c.state='verified' AND c.check_problem IS NULL
		WHERE l.kind='run-snapshot' AND l.state='packed' AND l.lifecycle='durable' AND l.dropped_at IS NULL AND l.store_id=$2
		AND l.source_id ~ '~[0-9]+$' AND split_part(l.source_id,'~',1)=$1 AND (CASE WHEN l.source_id ~ '~[0-9]+$' THEN split_part(l.source_id,'~',2)::bigint END)>$5
		AND (CASE WHEN l.source_id ~ '~[0-9]+$' THEN split_part(l.source_id,'~',2)::bigint END)<=COALESCE(`+snapshotWall("$1", "$5::bigint")+`,`+noWall+`)
		ORDER BY (CASE WHEN l.source_id ~ '~[0-9]+$' THEN split_part(l.source_id,'~',2)::bigint END) LIMIT $6`, []any{run, source, storeID, root, seq, laterSnapshotsChecked}, func(rows *sql.Rows) error {
		var l LaterSnapshot
		if err := rows.Scan(&l.ObjectID, &l.Month, &l.ManifestSHA256); err != nil {
			return err
		}
		later = append(later, l)
		return nil
	})
	return later, err
}

var ErrCoverageRefused = errors.New("coverage not recorded")

func (s *Store) RecordCoverage(ctx context.Context, executorID, objectID, storeID, outputID string, dropped int, covered bool) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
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
	if !served {
		return fmt.Errorf("%w: executor %s does not serve durable store %s", ErrCoverageRefused, executorID, storeID)
	}
	var kind, sourceID, sourceStore string
	var gone, checked bool
	var projectID sql.NullString
	var packBytes int64
	err = tx.QueryRowContext(ctx, `SELECT kind,source_id,store_id,dropped_at IS NOT NULL,coverage_checked_at IS NOT NULL,project_scope_id,COALESCE(pack_bytes,0) FROM data_objects WHERE id=$1 FOR UPDATE`, objectID).
		Scan(&kind, &sourceID, &sourceStore, &gone, &checked, &projectID, &packBytes)
	if errors.Is(err, sql.ErrNoRows) || err == nil && kind != ObjectRunSnapshot {
		return fmt.Errorf("%w: %s is no run snapshot", ErrCoverageRefused, objectID)
	}
	if err != nil {
		return err
	}
	if gone || checked {
		return tx.Commit()
	}
	if seq, numbered := snapshotSeq(sourceID); numbered {
		var walled bool
		if err = tx.QueryRowContext(ctx, `SELECT `+snapshotWall("$1", "$2::bigint")+` IS NOT NULL`, RunOfSnapshot(sourceID), seq).Scan(&walled); err != nil {
			return err
		}
		if walled {
			return tx.Commit()
		}
	}
	removed, err := RemovedCheckpointFilesTx(ctx, tx, RunOfSnapshot(sourceID), sourceStore)
	if err != nil {
		return err
	}
	if !covered && dropped != len(removed) {
		return tx.Commit()
	}
	t := dbtx.Now()
	if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET coverage_checked_at=$1 WHERE id=$2`, t, objectID); err != nil {
		return err
	}
	if covered {
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM data_objects o JOIN object_copies c ON c.object_id=o.id AND c.store_id=$3 AND c.state='verified' AND c.check_problem IS NULL
			WHERE o.id=$1 AND o.kind='output' AND o.source_id=$2 AND o.state='packed' AND o.lifecycle='durable' AND o.dropped_at IS NULL)`, outputID, RunOfSnapshot(sourceID), storeID).Scan(&covered)
		if err != nil {
			return err
		}
	}
	if covered {
		why, err := PinnedSourceTx(ctx, tx, objectID)
		if err != nil {
			return err
		}
		var fetching int
		if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM object_placements WHERE object_id=$1 AND state='fetching'`, objectID).Scan(&fetching); err != nil {
			return err
		}
		if why == "" && fetching == 0 {
			reason := "every file of it is in its run's output (" + RunOfSnapshot(sourceID) + ")"
			if len(removed) > 0 {
				reason = "every file of it is in its run's output (" + RunOfSnapshot(sourceID) + ") or a checkpoint dropped from it"
			}
			if err = dropSnapshotTx(ctx, tx, objectID, projectID, packBytes, reason, t); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func dropEmptySnapshotsTx(ctx context.Context, tx *sql.Tx, executorID string) error {
	type empty struct {
		objectID  string
		projectID sql.NullString
		packBytes int64
	}
	var found []empty
	err := dbtx.EachRow(ctx, tx, `SELECT s.id,s.project_scope_id,COALESCE(s.pack_bytes,0) FROM data_objects s
		WHERE s.executor_id=$1 AND s.kind='run-snapshot' AND s.state='packed' AND s.lifecycle='durable' AND s.dropped_at IS NULL AND s.files=0
		AND NOT (s.present_listed AND `+keptCheckpoint("s")+`)
		AND NOT EXISTS(SELECT 1 FROM object_placements p WHERE p.object_id=s.id AND p.state='fetching')
		ORDER BY s.id LIMIT $2 FOR UPDATE OF s SKIP LOCKED`, []any{executorID, coverageBatch}, func(rows *sql.Rows) error {
		var e empty
		if err := rows.Scan(&e.objectID, &e.projectID, &e.packBytes); err != nil {
			return err
		}
		found = append(found, e)
		return nil
	})
	if err != nil {
		return err
	}
	t := dbtx.Now()
	for _, e := range found {
		why, err := PinnedSourceTx(ctx, tx, e.objectID)
		if err != nil {
			return err
		}
		if why != "" {
			continue
		}
		if err = dropSnapshotTx(ctx, tx, e.objectID, e.projectID, e.packBytes, "it holds no file", t); err != nil {
			return err
		}
	}
	return nil
}

func dropSnapshotTx(ctx context.Context, tx *sql.Tx, objectID string, projectID sql.NullString, packBytes int64, reason, t string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE data_objects SET lifecycle='temporal',dropped_at=$1,updated_at=$1 WHERE id=$2 AND dropped_at IS NULL`, t, objectID); err != nil {
		return err
	}
	var project *string
	if projectID.Valid {
		project = &projectID.String
	}
	return dbtx.AppendEvent(ctx, tx, "data_dropped", project, "object", objectID, nil, map[string]any{
		"actor": "kairo", "reason": reason, "pack_bytes": packBytes})
}

func (s *Store) RecordSupersession(ctx context.Context, executorID, objectID, storeID string, later []string, dropped int, covered bool) error {
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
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
	if !served {
		return fmt.Errorf("%w: executor %s does not serve durable store %s", ErrCoverageRefused, executorID, storeID)
	}
	var kind, sourceID, sourceStore string
	var gone bool
	var projectID sql.NullString
	var packBytes int64
	err = tx.QueryRowContext(ctx, `SELECT kind,source_id,store_id,dropped_at IS NOT NULL,project_scope_id,COALESCE(pack_bytes,0) FROM data_objects WHERE id=$1 FOR UPDATE`, objectID).
		Scan(&kind, &sourceID, &sourceStore, &gone, &projectID, &packBytes)
	if errors.Is(err, sql.ErrNoRows) || err == nil && kind != ObjectRunSnapshot {
		return fmt.Errorf("%w: %s is no run snapshot", ErrCoverageRefused, objectID)
	}
	if err != nil {
		return err
	}
	if gone {
		return tx.Commit()
	}
	run := RunOfSnapshot(sourceID)
	seq, ok := snapshotSeq(sourceID)
	if !ok {
		return fmt.Errorf("%w: %s is no numbered run snapshot", ErrCoverageRefused, objectID)
	}
	removed, err := RemovedCheckpointFilesTx(ctx, tx, run, sourceStore)
	if err != nil {
		return err
	}
	t := dbtx.Now()
	if covered && dropped <= len(removed) {
		for _, id := range later {
			var ok bool
			if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM data_objects l JOIN object_copies c ON c.object_id=l.id AND c.store_id=$2 AND c.state='verified' AND c.check_problem IS NULL
				WHERE l.id=$1 AND l.kind='run-snapshot' AND l.state='packed' AND l.lifecycle='durable' AND l.dropped_at IS NULL AND l.store_id=$3
				AND l.source_id ~ '~[0-9]+$' AND split_part(l.source_id,'~',1)=$4 AND (CASE WHEN l.source_id ~ '~[0-9]+$' THEN split_part(l.source_id,'~',2)::bigint END)>$5
				AND (CASE WHEN l.source_id ~ '~[0-9]+$' THEN split_part(l.source_id,'~',2)::bigint END)<=COALESCE(`+snapshotWall("$4", "$5::bigint")+`,`+noWall+`))`, id, storeID, sourceStore, run, seq).Scan(&ok); err != nil {
				return err
			}
			covered = covered && ok
		}
	} else {
		covered = false
	}
	if covered {
		why, err := PinnedSourceTx(ctx, tx, objectID)
		if err != nil {
			return err
		}
		var fetching int
		if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM object_placements WHERE object_id=$1 AND state='fetching'`, objectID).Scan(&fetching); err != nil {
			return err
		}
		covered = why == "" && fetching == 0
	}
	if covered {
		if err = dropSnapshotTx(ctx, tx, objectID, projectID, packBytes, "every file of it is in a later snapshot of its run ("+run+") or a checkpoint dropped from it", t); err != nil {
			return err
		}
		return tx.Commit()
	}
	if dropped == len(removed) {
		if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET supersession_checked_at=$1 WHERE id=$2`, t, objectID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func snapshotSeq(sourceID string) (int64, bool) {
	i := strings.LastIndex(sourceID, "~")
	if i <= 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(sourceID[i+1:], 10, 64)
	return n, err == nil && n > 0
}
