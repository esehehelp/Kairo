// Package data is the store's data lifecycle (README: Data stores,
// Architecture): the stores as declared and as their executors observe
// them, the objects packed into them (imports, run outputs, checkpoints, run
// snapshots, temporal data), their verified copies, replicas and
// placements, the fetches, packs, transfers, landings and evictions ordered
// of the executors, and what is deleted and when (lifecycle.go has the
// states).
//
// The store (package store) embeds a Store: its planner and orchestration
// call into this package, which calls back only through Orchestration.
package data

import (
	"context"
	"database/sql"

	"kairo/internal/store/dbtx"
)

// Orchestration is what the data lifecycle asks of the orchestration.
type Orchestration interface {
	// EnsureProject is the id of the project scope named name, made when
	// there is none yet (a durable copy of a project not declared here is
	// adopted into it).
	EnsureProject(ctx context.Context, tx *sql.Tx, name string) (string, error)
	// RerunTask orders a rerun of the task of scope taskScopeID for
	// request, as Kairo's own, to be planned onto node: its execution
	// ordinal.
	RerunTask(ctx context.Context, tx *sql.Tx, taskScopeID, request, node string) (int, error)
}

// Store is the data lifecycle's part of the store.
type Store struct {
	// db is the store's pool (dbtx has how it is read and written).
	db     *sql.DB
	policy DataPolicy
	orch   Orchestration
}

// New is the data lifecycle on the pool db, with the default policy.
func New(db *sql.DB, orch Orchestration) *Store {
	return &Store{db: db, orch: orch,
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
