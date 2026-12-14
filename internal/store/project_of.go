package store

import (
	"context"
	"database/sql"
	"errors"
)

func (s *Store) ProjectOfScope(ctx context.Context, scopeID string) (string, error) {
	var project string
	err := s.db.QueryRowContext(ctx, `WITH RECURSIVE up(id,kind,parent_id,external_key,depth) AS (
			SELECT id,kind,parent_id,external_key,0 FROM coordination_scopes WHERE id=$1
			UNION ALL SELECT s.id,s.kind,s.parent_id,s.external_key,up.depth+1 FROM coordination_scopes s JOIN up ON s.id=up.parent_id WHERE up.depth<8)
		SELECT external_key FROM up WHERE kind='project' LIMIT 1`, scopeID).Scan(&project)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return project, err
}

func (s *Store) ProjectOfExecution(ctx context.Context, executionID string) (string, error) {
	var scopeID string
	err := s.db.QueryRowContext(ctx, `SELECT project_scope_id FROM execution_requests WHERE id=$1`, executionID).Scan(&scopeID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	return s.ProjectOfScope(ctx, scopeID)
}
