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

func TestAWriterLockStillHeldIsReported(t *testing.T) {
	store := openCoordinationStore(t)
	tx, err := store.beginWrite(dbtx.WithHolder(context.Background(), "a stuck writer"))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	holding := store.WriterLockHolding(10 * time.Millisecond)
	if len(holding) != 1 || holding[0].Holder != "a stuck writer" || holding[0].Total < 10*time.Millisecond {
		t.Fatalf("holding: %+v", holding)
	}
	if long := store.WriterLockHolding(time.Hour); len(long) != 0 {
		t.Fatalf("held an hour: %+v", long)
	}
	tx.Rollback()
	if after := store.WriterLockHolding(0); len(after) != 0 {
		t.Fatalf("after its rollback: %+v", after)
	}
}
