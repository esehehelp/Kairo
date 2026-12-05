package hardware

import (
	"context"
	"database/sql"

	"kairo/internal/store/dbtx"
)

type Store struct {
	db *sql.DB
}

func New(db *sql.DB) *Store { return &Store{db: db} }

func (s *Store) beginWrite(ctx context.Context) (*sql.Tx, error) { return dbtx.BeginWrite(ctx, s.db) }

func (s *Store) execUnlocked(ctx context.Context, query string, args ...any) (sql.Result, error) {
	tx, err := dbtx.BeginUnlockedWrite(ctx, s.db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return result, tx.Commit()
}
