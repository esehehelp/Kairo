package data

import (
	"context"
	"database/sql"

	"kairo/internal/store/dbtx"
)

type Orchestration interface {
	EnsureProject(ctx context.Context, tx *sql.Tx, name string) (string, error)
	RerunTask(ctx context.Context, tx *sql.Tx, taskScopeID, request, node string) (int, error)
}

type Store struct {
	db     *sql.DB
	policy DataPolicy
	orch   Orchestration
	growth *growthCache
}

func New(db *sql.DB, orch Orchestration) *Store {
	return &Store{db: db, orch: orch, growth: &growthCache{},
		policy: DataPolicy{ScrubInterval: DefaultScrubInterval, ScrubBytesPerDay: DefaultScrubBytesPerDay}}
}

func (s *Store) beginWrite(ctx context.Context) (*sql.Tx, error) { return dbtx.BeginWrite(ctx, s.db) }

func (s *Store) beginUnlockedWrite(ctx context.Context) (*sql.Tx, error) {
	return dbtx.BeginUnlockedWrite(ctx, s.db)
}

func (s *Store) beginRead(ctx context.Context) (*sql.Tx, error) { return dbtx.BeginRead(ctx, s.db) }

func (s *Store) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return dbtx.Exec(ctx, s.db, query, args...)
}
