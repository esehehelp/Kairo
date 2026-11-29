package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

// Snapshots a run's output covers (README: Run snapshots): once a run has
// ended and its output is on a durable store, each of its run snapshots on
// the same store is checked against it by the executor serving the store
// (the file lists are beside the copies there, not in the daemon): a snapshot
// every file of which (its path, size and sha256) is in the output holds
// nothing the output does not, and is dropped (data_drop.go: only its file
// list is kept, its copies removed); one that holds something else (a file
// the run overwrote or removed later) is kept. Each snapshot is checked once
// (coverage_checked_at), a few at a time.

// coverageBatch bounds the coverage checks one CopiesToMake orders.
const coverageBatch = 50

// CoverCheck asks for a run snapshot's copy to be checked against its run's
// output's copy on the same store (in OutputMonth), each file list read as
// recorded (its sha256): a list read short covers nothing.
type CoverCheck struct {
	OutputID             string `json:"output_id"`
	OutputMonth          string `json:"output_month"`
	ManifestSHA256       string `json:"manifest_sha256,omitempty"`
	OutputManifestSHA256 string `json:"output_manifest_sha256,omitempty"`
}

// coverageOrdersTx are the run snapshots executor me is to check against
// their run's output, both with a good copy on a durable store it serves.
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
	err := dbtx.EachRow(ctx, tx, `SELECT DISTINCT ON (s.id) s.id,cs.store_id,cs.root,cs.month,o.id,co.month,COALESCE(s.manifest_sha256,''),COALESCE(o.manifest_sha256,'') FROM data_objects s
		JOIN object_copies cs ON cs.object_id=s.id AND cs.state='verified' AND cs.check_problem IS NULL
		JOIN unnest($1::text[],$2::text[]) AS st(store_id,root) ON st.store_id=cs.store_id AND st.root=cs.root
		JOIN data_objects o ON o.kind='output' AND o.source_id=split_part(s.source_id,'~',1) AND o.state='packed' AND o.lifecycle='durable' AND o.dropped_at IS NULL
		JOIN object_copies co ON co.object_id=o.id AND co.store_id=cs.store_id AND co.root=cs.root AND co.state='verified' AND co.check_problem IS NULL
		WHERE s.kind='run-snapshot' AND s.state='packed' AND s.lifecycle='durable' AND s.dropped_at IS NULL AND s.coverage_checked_at IS NULL
		ORDER BY s.id,o.packed_at DESC LIMIT $3`, []any{ids, roots, coverageBatch}, func(rows *sql.Rows) error {
		o := CopyOrder{CoveredBy: &CoverCheck{}}
		if err := rows.Scan(&o.ObjectID, &o.StoreID, &o.Root, &o.Month, &o.CoveredBy.OutputID, &o.CoveredBy.OutputMonth, &o.CoveredBy.ManifestSHA256, &o.CoveredBy.OutputManifestSHA256); err != nil {
			return err
		}
		out = append(out, o)
		return nil
	})
	return out, err
}

// ErrCoverageRefused: a coverage report for no snapshot this executor was to
// check.
var ErrCoverageRefused = errors.New("coverage not recorded")

// RecordCoverage records what executorID found checking run snapshot
// objectID's copy on storeID against output outputID of its run: covered,
// it is dropped (unless an input in use names it, it is being brought
// somewhere, or that output is no longer durable with a good copy on
// storeID now: what covered it is gone); not, it is kept. Either way it is
// not checked again.
func (s *Store) RecordCoverage(ctx context.Context, executorID, objectID, storeID, outputID string, covered bool) error {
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
	var kind, sourceID string
	var dropped, checked bool
	var projectID sql.NullString
	var packBytes int64
	err = tx.QueryRowContext(ctx, `SELECT kind,source_id,dropped_at IS NOT NULL,coverage_checked_at IS NOT NULL,project_scope_id,COALESCE(pack_bytes,0) FROM data_objects WHERE id=$1 FOR UPDATE`, objectID).
		Scan(&kind, &sourceID, &dropped, &checked, &projectID, &packBytes)
	if errors.Is(err, sql.ErrNoRows) || err == nil && kind != ObjectRunSnapshot {
		return fmt.Errorf("%w: %s is no run snapshot", ErrCoverageRefused, objectID)
	}
	if err != nil {
		return err
	}
	if dropped || checked {
		return tx.Commit()
	}
	t := dbtx.Now()
	if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET coverage_checked_at=$1 WHERE id=$2`, t, objectID); err != nil {
		return err
	}
	// what it was checked against: still its run's output, durable, with a
	// good copy where it was compared (a report reaches the daemon after the
	// check; the output may have been dropped or found damaged meanwhile)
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
			if _, err = tx.ExecContext(ctx, `UPDATE data_objects SET lifecycle='temporal',dropped_at=$1,updated_at=$1 WHERE id=$2 AND dropped_at IS NULL`, t, objectID); err != nil {
				return err
			}
			var project *string
			if projectID.Valid {
				project = &projectID.String
			}
			if err = dbtx.AppendEvent(ctx, tx, "data_dropped", project, "object", objectID, nil, map[string]any{
				"actor": "kairo", "reason": "every file of it is in its run's output (" + RunOfSnapshot(sourceID) + ")", "pack_bytes": packBytes}); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}
