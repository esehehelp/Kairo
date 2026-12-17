package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"kairo/internal/store/provenance"
)

type (
	SourceSnapshot = provenance.SourceSnapshot
	LaunchSource   = provenance.LaunchSource
)

var ErrSourceInvalid = provenance.ErrSourceInvalid

func CheckSourceSnapshot(snap SourceSnapshot) error { return provenance.CheckSourceSnapshot(snap) }

func (s *Store) RecordSourceSnapshot(ctx context.Context, snap SourceSnapshot) error {
	return provenance.RecordSourceSnapshot(ctx, s.db, snap)
}

func (s *Store) SourceSnapshotByID(ctx context.Context, id string) (SourceSnapshot, error) {
	return provenance.SourceSnapshotByID(ctx, s.db, id)
}

func (s *Store) ListSourceSnapshots(ctx context.Context, project string, limit int) ([]SourceSnapshot, error) {
	return provenance.ListSourceSnapshots(ctx, s.db, project, listLimit(limit))
}

func launchSourceTx(ctx context.Context, q queryer, executionID string) (*LaunchSource, error) {
	return provenance.LaunchSourceOf(ctx, q, executionID)
}

func launchStreamSourceTx(ctx context.Context, q queryer, executionID string) (*LaunchSource, error) {
	return provenance.LaunchStreamSourceOf(ctx, q, executionID)
}

func taskSourceTx(ctx context.Context, q queryer, taskScopeID string) (string, error) {
	return provenance.TaskSource(ctx, q, taskScopeID)
}

func sourceKnownTx(ctx context.Context, q queryer, id string) (bool, error) {
	return provenance.SourceKnown(ctx, q, id)
}

func taskImageTx(ctx context.Context, q queryer, taskScopeID string) (string, error) {
	return provenance.TaskImage(ctx, q, taskScopeID)
}

func launchImageTx(ctx context.Context, q queryer, executionID string) (string, error) {
	return provenance.LaunchImage(ctx, q, executionID)
}

func (s *Store) SourcesInUse(ctx context.Context, _ string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM (SELECT source_snapshot_id AS id FROM execution_requests WHERE state<>'terminal' UNION SELECT stream_snapshot_id FROM execution_requests WHERE state<>'terminal') s WHERE id IS NOT NULL ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (s *Store) SourceNeededOnNode(ctx context.Context, id, nodeID string) (bool, error) {
	var needed bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM leases l JOIN executors x ON x.id=l.executor_id JOIN execution_requests e ON e.id=l.execution_id
		WHERE x.node_id=$2 AND l.state IN('reserved','prepared','active','releasing','revocation_requested') AND (e.source_snapshot_id=$1 OR e.stream_snapshot_id=$1))`, id, nodeID).Scan(&needed)
	return needed, err
}

func refusePrunedSourceTx(ctx context.Context, q queryer, name, id string) error {
	var pruned bool
	err := q.QueryRowContext(ctx, `SELECT pruned_at IS NOT NULL FROM source_snapshots WHERE id=$1`, id).Scan(&pruned)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !pruned {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: snapshot %s of source %q was removed for age and not sent again (kairo project apply sends it)", ErrSourceInvalid, id, name)
}
