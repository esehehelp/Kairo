package store

import (
	"context"
	"strings"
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

func TestABusyOrStuckWriterLockIsAnAlert(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	busy := func() []ControlAlert {
		t.Helper()
		alerts, err := store.ControlAlerts(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var out []ControlAlert
		for _, a := range alerts {
			if a.Kind == AlertWriterLockBusy {
				out = append(out, a)
			}
		}
		return out
	}
	if a := busy(); len(a) != 0 {
		t.Fatalf("an idle lock: %+v", a)
	}
	window := 10 * time.Minute
	store.noteLockWindow([]dbtx.LockHold{{Holder: "room loop", Count: 33, Total: 280 * time.Second, Max: 27 * time.Second},
		{Holder: "POST /api/agent/reserve-next", Count: 37, Total: 240 * time.Second, Max: 17 * time.Second}}, window, time.Now())
	if a := busy(); len(a) != 1 || a[0].Subject != "daemon" || !strings.Contains(a[0].Message, "held 87%") || !strings.Contains(a[0].Message, "room loop 47% (at most 27.0 s)") {
		t.Fatalf("a lock held 87%% of ten minutes: %+v", a)
	}
	store.noteLockWindow([]dbtx.LockHold{{Holder: "room loop", Count: 60, Total: 120 * time.Second, Max: time.Second}}, window, time.Now())
	if a := busy(); len(a) != 0 {
		t.Fatalf("a lock held 20%% of ten minutes: %+v", a)
	}
	store.noteLockWindow([]dbtx.LockHold{{Holder: "room loop", Count: 33, Total: 500 * time.Second, Max: 27 * time.Second}}, window, time.Now().Add(-20*time.Minute))
	if a := busy(); len(a) != 0 {
		t.Fatalf("a busy window that ended 20 minutes ago: %+v", a)
	}
	defer func(was time.Duration) { lockStuckAfter = was }(lockStuckAfter)
	lockStuckAfter = 10 * time.Millisecond
	tx, err := store.beginWrite(dbtx.WithHolder(ctx, "a stuck writer"))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if a := busy(); len(a) != 1 || a[0].Subject != "a stuck writer" {
		t.Fatalf("a writer holding the lock past the limit: %+v", a)
	}
	tx.Rollback()
	if a := busy(); len(a) != 0 {
		t.Fatalf("after it let go: %+v", a)
	}
}

func TestAHoldSpanningTwoWindowsIsCountedInEach(t *testing.T) {
	store := openCoordinationStore(t)
	store.WriterLockHolds()
	tx, err := store.beginWrite(dbtx.WithHolder(context.Background(), "a long writer"))
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	first, _ := store.WriterLockHolds()
	time.Sleep(60 * time.Millisecond)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	second, window := store.WriterLockHolds()
	find := func(holds []dbtx.LockHold) dbtx.LockHold {
		for _, h := range holds {
			if h.Holder == "a long writer" {
				return h
			}
		}
		return dbtx.LockHold{}
	}
	a, b := find(first), find(second)
	if a.Total < 50*time.Millisecond || a.Count != 0 {
		t.Fatalf("the window it was taken in, still held: %+v", a)
	}
	if b.Count != 1 || b.Total < 50*time.Millisecond || b.Total > window || b.Max < 110*time.Millisecond {
		t.Fatalf("the window it ended in (%s): %+v; its part before is not counted again, its whole length is its max", window, b)
	}
}

func TestAStatementUnderTheWriterLockIsCappedAndASlowOneIsNamed(t *testing.T) {
	store := openCoordinationStore(t)
	previous := dbtx.SlowStatementAfter
	dbtx.SlowStatementAfter = 50 * time.Millisecond
	t.Cleanup(func() { dbtx.SlowStatementAfter = previous })
	var slow []dbtx.SlowStatement
	store.OnSlowLockedStatement(func(s dbtx.SlowStatement) { slow = append(slow, s) })
	ctx := dbtx.WithHolder(context.Background(), "a slow writer")
	tx, err := store.beginWrite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var cap string
	if err := tx.QueryRowContext(ctx, `SHOW statement_timeout`).Scan(&cap); err != nil {
		t.Fatal(err)
	}
	if cap != "1min" {
		t.Fatalf("statement_timeout under the writer lock %q", cap)
	}
	if _, err := tx.ExecContext(ctx, `SELECT 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_sleep(0.1)`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `SELECT pg_sleep(0.1)`); err != nil {
		t.Fatal(err)
	}
	if len(slow) != 1 || slow[0].Holder != "a slow writer" || !strings.Contains(slow[0].SQL, "pg_sleep") || slow[0].Took < 100*time.Millisecond || slow[0].Error != "" {
		t.Fatalf("slow statements named: %+v", slow)
	}
}
