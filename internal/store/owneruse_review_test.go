package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func (c *planCluster) yieldCount(attemptID string) int {
	c.t.Helper()
	var n int
	if err := c.store.db.QueryRow(`SELECT COUNT(*) FROM yield_terminations WHERE attempt_id=$1`, attemptID).Scan(&n); err != nil {
		c.t.Fatal(err)
	}
	return n
}

func TestAnOwnersUseUntilAnyOffsetIsKeptInUTCAndReconciled(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 8000, 32, 100)
	uses, err := c.store.UseNodeAsOwner(c.ctx, "a", OwnerUseRequest{CPU: true, Until: "2099-01-01T00:00:00+16:00", Actor: "tester"})
	if err != nil || len(uses) != 1 || uses[0].Until != "2098-12-31T08:00:00Z" {
		t.Fatalf("owner use: %+v %v", uses, err)
	}
	if _, err := c.store.ReconcileOwnerUse(c.ctx); err != nil {
		t.Fatalf("an until with an offset PostgreSQL does not take: %v", err)
	}
}

func TestWorkDoesNotGiveWayToAnOwnersUseThatEndedSinceItWasRead(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 8000, 32, 100)
	c.submit(planSpec("job", "p", 0))
	job := c.start("exec-a")
	c.submit(persistentStrong(planSpec("serve", "infer", 0)))
	serve := c.start("exec-a")
	claim := manualOwnerPrefix + "a-cpu"
	if _, err := c.store.UseNodeAsOwner(c.ctx, "a", OwnerUseRequest{CPU: true, Actor: "tester"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.OwnerDone(c.ctx, "a", "tester"); err != nil {
		t.Fatal(err)
	}
	for _, l := range []*Launch{serve, job} {
		if err := c.store.giveWay(c.ctx, l.Attempt.ID, ClaimOwnerUse, "its owner uses cpu", claim); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s gave way to an owner use already done: %v", l.Execution.ID, err)
		}
	}
	if _, err := c.store.UseNodeAsOwner(c.ctx, "a", OwnerUseRequest{CPU: true, Until: time.Now().Add(time.Hour).UTC().Format(time.RFC3339), Actor: "tester"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE external_claims SET evidence_json=$1 WHERE id=$2`, `{"source":"manual","until":"`+time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano)+`"}`, claim); err != nil {
		t.Fatal(err)
	}
	for _, l := range []*Launch{serve, job} {
		if err := c.store.giveWay(c.ctx, l.Attempt.ID, ClaimOwnerUse, "its owner uses cpu", claim); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s gave way to an owner use whose until has passed: %v", l.Execution.ID, err)
		}
	}
	if n := c.yieldCount(serve.Attempt.ID); n != 0 {
		t.Fatalf("the strong service was killed: %d", n)
	}
	if got := c.suspendsFor(); len(got) != 0 {
		t.Fatalf("suspends: %v", got)
	}
}

func TestAPersistentAttemptAlreadyEndingIsNotKilledToo(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 8000, 32, 100)
	c.submit(persistent(planSpec("serve", "infer", 0)))
	serve := c.start("exec-a")
	if err := c.store.RecordTerminal(context.Background(), serve.Attempt.ID, serve.Lease.ID, serve.Lease.CoordinationEpoch, 137, ""); err != nil {
		t.Fatal(err)
	}
	if err := c.store.giveWay(c.ctx, serve.Attempt.ID, OriginMemoryPressure, "node a is short of RAM", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an attempt that had already exited was asked to yield: %v", err)
	}
	if n := c.yieldCount(serve.Attempt.ID); n != 0 {
		t.Fatalf("its exit would be read as a yield: %d", n)
	}
}

func TestAPersistentTaskKilledSoonForMemoryPressureStartsAgainLaterEachTime(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	var scopeID string
	if err := store.db.QueryRow(`SELECT task_scope_id FROM orchestration_tasks WHERE name='serve'`).Scan(&scopeID); err != nil {
		t.Fatal(err)
	}
	delay := func() time.Duration {
		t.Helper()
		tx, err := store.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		d, _, err := persistentRestartDelayTx(ctx, tx, scopeID)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	for i, want := range []time.Duration{persistentFirstDelay, 2 * persistentFirstDelay, 4 * persistentFirstDelay} {
		persistentExecutions(t, store)
		launch := startNextPersistent(t, store)
		if err := store.killPersistent(ctx, launch.Attempt.ID, launch.Execution.ID, OriginMemoryPressure, "node short of RAM", ""); err != nil {
			t.Fatal(err)
		}
		endPersistent(t, store, launch, 143)
		if d := delay(); d != want {
			t.Fatalf("after %d kills for memory pressure soon after it started: %s, want %s", i+1, d, want)
		}
		if _, err := store.testExec(`UPDATE execution_requests SET terminal_at=$1 WHERE id=$2`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), launch.Execution.ID); err != nil {
			t.Fatal(err)
		}
	}
}
