package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"kairo/internal/store/dbtx"
)

func TestPollsQueuedBehindAPassDoNotEachPlanAgain(t *testing.T) {
	store, _, _ := startCooperativeExecution(t, "pass-gate-running")
	ctx := context.Background()
	store.SetPassThrottle(2 * time.Second)
	if _, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec("pass-gate-waiting")); err != nil {
		t.Fatal(err)
	}
	if got, err := store.ReserveNext(ctx, "executor"); err != nil || got != nil {
		t.Fatalf("a second execution placed on the one GPU: %+v %v", got, err)
	}
	staleWait := func() {
		t.Helper()
		if _, err := store.testExec(`UPDATE admission_waits SET detail_json='{"message":"stale"}',updated_at=$1`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
	}
	staleWait()
	store.lastPass.Store(0)
	holder, err := store.beginWrite(dbtx.WithHolder(ctx, "a long pass"))
	if err != nil {
		t.Fatal(err)
	}
	const polls = 4
	var wg sync.WaitGroup
	for range polls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got, err := store.ReserveNext(ctx, "executor"); err != nil || got != nil {
				t.Errorf("a poll: %+v %v", got, err)
			}
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		var queued int
		if err := store.db.QueryRow(`SELECT COUNT(*) FROM pg_locks WHERE locktype='advisory' AND NOT granted`).Scan(&queued); err != nil {
			t.Fatal(err)
		}
		if queued >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no poll queued for the writer lock")
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	store.WriterLockHolds()
	holder.Rollback()
	wg.Wait()
	holds, _ := store.WriterLockHolds()
	passes := 0
	for _, h := range holds {
		if h.Holder != "a long pass" {
			passes += h.Count
		}
	}
	if passes != 1 {
		t.Fatalf("%d polls queued behind one pass, with nothing new, planned %d times: %+v", polls, passes, holds)
	}
	if _, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec("pass-gate-new")); err != nil {
		t.Fatal(err)
	}
	for i, want := range []int{1, 0} {
		if got, err := store.ReserveNext(ctx, "executor"); err != nil || got != nil {
			t.Fatalf("poll %d: %+v %v", i, got, err)
		}
		if holds, _ := store.WriterLockHolds(); len(holds) != want {
			t.Fatalf("poll %d after a new execution waits: planned %+v, want %d passes", i, holds, want)
		}
	}
	store.passTurn <- struct{}{}
	store.lastPass.Store(0)
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if got, err := store.ReserveNext(short, "executor"); !errors.Is(err, context.DeadlineExceeded) || got != nil {
		t.Fatalf("a poll that gave up waiting for its turn: %+v %v", got, err)
	}
	<-store.passTurn
	if holds, _ := store.WriterLockHolds(); len(holds) != 0 {
		t.Fatalf("a poll that gave up waiting for its turn planned: %+v", holds)
	}
	staleWait()
	if got, err := store.ReserveNext(ctx, "executor"); err != nil || got != nil {
		t.Fatalf("a poll once the turn is free: %+v %v", got, err)
	}
	if holds, _ := store.WriterLockHolds(); len(holds) != 1 {
		t.Fatalf("a poll once the turn is free, past the idle gate: %+v", holds)
	}
}
