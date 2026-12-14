package store

import (
	"context"
	"testing"
	"time"

	"kairo/internal/store/dbtx"
)

func TestTheWriterLockIsTimedPerHolder(t *testing.T) {
	store := openCoordinationStore(t)
	store.WriterLockHolds()
	ctx := dbtx.WithHolder(context.Background(), "a slow writer")
	for range 2 {
		tx, err := store.beginWrite(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, `SELECT pg_sleep(0.05)`); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := store.beginWrite(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	tx.Rollback()
	holds, window := store.WriterLockHolds()
	byHolder := map[string]dbtx.LockHold{}
	for _, h := range holds {
		byHolder[h.Holder] = h
	}
	slow := byHolder["a slow writer"]
	if slow.Count != 2 || slow.Total < 100*time.Millisecond || slow.Max < 50*time.Millisecond || window <= 0 {
		t.Fatalf("a slow writer: %+v of %s, all %+v", slow, window, holds)
	}
	if byHolder["(unnamed)"].Count != 1 {
		t.Fatalf("a writer with no name, rolled back: %+v", holds)
	}
	if again, _ := store.WriterLockHolds(); len(again) != 0 {
		t.Fatalf("taken twice: %+v", again)
	}
}
