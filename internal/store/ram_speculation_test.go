package store

import (
	"strings"
	"testing"
	"time"
)

func justStartedServe(t *testing.T, ran ...ExecutionSpec) (*planCluster, *Launch) {
	t.Helper()
	c := newPlanCluster(t)
	c.store.SetSchedulingPolicy(SchedulingPolicy{RAMSettle: 10 * time.Minute})
	c.node("a", 2, 16000, 64, 500)
	for _, spec := range ran {
		c.ranHolding(spec, 24*gib)
	}
	c.submit(persistent(planSpec("serve", "p1", 1)))
	launch := c.start("exec-a")
	var unknown bool
	if err := c.store.db.QueryRow(`SELECT ram_unknown FROM leases WHERE id=$1`, launch.Lease.ID).Scan(&unknown); err != nil || !unknown {
		t.Fatalf("lease of serve: ram_unknown %v %v", unknown, err)
	}
	return c, launch
}

func (c *planCluster) using(launch *Launch, ram int64) {
	c.t.Helper()
	if err := c.store.RecordAttemptUsage(c.ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &ram}); err != nil {
		c.t.Fatal(err)
	}
}

func TestAPersistentServerIsNotKilledForWorkItsOwnRAMNotKnownYetHoldsBack(t *testing.T) {
	c, serve := justStartedServe(t)
	c.using(serve, 2*gib)
	diag := c.submit(planSpec("diag", "p2", 0))
	asked, err := c.store.EnsureRoom(c.ctx, "exec-a")
	if err != nil || len(asked) != 0 {
		t.Fatalf("room: %v %v", asked, err)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside a server whose RAM is not known", r.Execution.ClientRequestID)
	}
	w := c.wait(diag.ID)
	if w.Reason != "ram_unknown" || !strings.Contains(w.Message, "; nothing is stopped for it: it waits for p1/serve (persistent)'s RAM to be measured, until ") {
		t.Fatalf("diag waits for %+v", w)
	}
	c.started(serve, 11*time.Minute)
	c.using(serve, 2*gib)
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 0 {
		t.Fatalf("room once settled: %v %v", asked, err)
	}
	c.expectReserved("exec-a", diag)
}

func TestAPersistentServerIsStillKilledForRAMReallyShortOnceItsRAMIsMeasured(t *testing.T) {
	c, serve := justStartedServe(t, planSpec("big", "p2", 0))
	c.started(serve, 11*time.Minute)
	c.using(serve, 50*gib)
	big := c.submit(planSpec("big", "p2", 0))
	asked, err := c.store.EnsureRoom(c.ctx, "exec-a")
	if err != nil || len(asked) != 1 || asked[0] != serve.Attempt.ID {
		t.Fatalf("room: %v %v", asked, err)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s before the kill", r.Execution.ClientRequestID)
	}
	if w := c.wait(big.ID); w.Reason != "insufficient_ram" {
		t.Fatalf("big waits for %+v", w)
	}
}

func TestAPersistentServerWhoseRAMIsNeverMeasuredIsStoppedAgainAfterTwiceTheSettleTime(t *testing.T) {
	c, serve := justStartedServe(t)
	c.using(serve, 2*gib)
	if _, err := c.store.exec(c.ctx, `UPDATE attempt_usage SET observed_at=$1 WHERE attempt_id=$2`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), serve.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	c.started(serve, 15*time.Minute)
	diag := c.submit(planSpec("diag", "p2", 0))
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 0 {
		t.Fatalf("room within twice the settle time: %v %v", asked, err)
	}
	c.reserve("exec-a")
	if w := c.wait(diag.ID); w.Reason != "ram_unknown" || !strings.Contains(w.Message, "it waits for p1/serve (persistent)'s RAM to be measured, until ") {
		t.Fatalf("diag waits for %+v", w)
	}
	c.started(serve, 21*time.Minute)
	if _, err := c.store.exec(c.ctx, `UPDATE admission_waits SET updated_at=$1 WHERE execution_id=$2`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), diag.ID); err != nil {
		t.Fatal(err)
	}
	c.reserve("exec-a")
	if w := c.wait(diag.ID); w.Reason != "ram_unknown" || !strings.Contains(w.Message, "; p1/serve (persistent)'s RAM was never measured in the 20 min since it started, so it may be stopped for it") {
		t.Fatalf("diag waits for %+v", w)
	}
	asked, err := c.store.EnsureRoom(c.ctx, "exec-a")
	if err != nil || len(asked) != 1 || asked[0] != serve.Attempt.ID {
		t.Fatalf("room: %v %v", asked, err)
	}
}

func TestWorkBesideWorkWhoseRAMIsNotKnownYetIsExpectedToStartOnceThatHasRunTheSettleTime(t *testing.T) {
	c := newPlanCluster(t)
	c.store.SetSchedulingPolicy(SchedulingPolicy{RAMSettle: 10 * time.Minute})
	c.node("a", 2, 16000, 64, 500)
	c.ranHolding(planSpec("snapshot", "p", 0), gib)
	c.ran(planSpec("train-1", "p2", 0), 5*time.Hour)
	c.submit(planSpec("train-2", "p2", 1))
	train := c.start("exec-a")
	c.started(train, 3*time.Minute)
	c.using(train, 2*gib)
	snapshot := c.submit(planSpec("snapshot", "p", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside work whose RAM is not known", r.Execution.ClientRequestID)
	}
	if w := c.wait(snapshot.ID); w.Reason != "ram_unknown" || !strings.Contains(w.Message, "expected to start in about 7 min") {
		t.Fatalf("snapshot waits for %+v", w)
	}
}

func TestWorkIsHeldForTheNodeWhereRAMNotKnownYetSettlesBeforeWorkElsewhereEnds(t *testing.T) {
	c := newPlanCluster(t)
	c.store.SetSchedulingPolicy(SchedulingPolicy{RAMSettle: 10 * time.Minute})
	c.node("a", 2, 16000, 64, 500)
	c.ranHolding(planSpec("job", "p", 1), gib)
	c.ran(planSpec("train-1", "p2", 0), 5*time.Hour)
	c.ranTook(planSpec("mid-1", "p3", 1), 40*time.Minute, 2*gib)
	c.submit(planSpec("train-2", "p2", 1))
	train := c.start("exec-a")
	c.node("b", 1, 16000, 64, 500)
	c.submit(planSpec("mid-2", "p3", 1))
	mid := c.start("exec-b")
	c.started(mid, 10*time.Minute)
	c.using(mid, 2*gib)
	c.started(train, 3*time.Minute)
	c.using(train, 2*gib)
	job := c.submit(planSpec("job", "p", 1))
	for _, executor := range []string{"exec-a", "exec-b"} {
		if r := c.reserve(executor); r != nil {
			t.Fatalf("%s reserved %s", executor, r.Execution.ClientRequestID)
		}
	}
	if w := c.wait(job.ID); w.Reason != "ram_unknown" || w.NodeID == nil || *w.NodeID != "a" || !strings.Contains(w.Message, "expected to start in about 7 min") {
		t.Fatalf("job waits for %+v", w)
	}
}

func TestTheGPUWorkWaitsForUntilRAMNotKnownYetSettlesIsHeldFromThenForIt(t *testing.T) {
	c := newPlanCluster(t)
	c.store.SetSchedulingPolicy(SchedulingPolicy{RAMSettle: 10 * time.Minute})
	c.node("a", 2, 16000, 64, 500)
	c.ranHolding(planSpec("job-1", "p", 1), gib)
	c.ran(planSpec("train-1", "p2", 0), 5*time.Hour)
	c.submit(planSpec("train-2", "p2", 1))
	train := c.start("exec-a")
	c.started(train, 3*time.Minute)
	c.using(train, 2*gib)
	first := c.submit(planSpec("job-2", "p", 1))
	second := c.submit(planSpec("job-3", "p", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside work whose RAM is not known", r.Execution.ClientRequestID)
	}
	if w := c.wait(first.ID); w.Reason != "ram_unknown" || !strings.Contains(w.Message, "expected to start in about 7 min") {
		t.Fatalf("first waits for %+v", w)
	}
	if w := c.wait(second.ID); !strings.Contains(w.Message, "expected to start in about 4h57m") {
		t.Fatalf("second, with the one spare GPU held for first, waits for %+v", w)
	}
}

func TestWorkIsNotExpectedToStartWhenRAMSettlesOnAGPUClaimedForGoodByThen(t *testing.T) {
	c := newPlanCluster(t)
	c.store.SetSchedulingPolicy(SchedulingPolicy{RAMSettle: 10 * time.Minute})
	c.node("a", 2, 16000, 64, 500)
	c.ranHolding(persistentStrong(planSpec("serve", "p3", 1)), gib)
	c.ranTook(planSpec("quick-1", "p3", 1), 3*time.Minute, gib)
	c.ranTook(planSpec("short-1", "p4", 1), 4*time.Minute, gib)
	c.ran(planSpec("train-1", "p2", 0), 5*time.Hour)
	c.submit(planSpec("short-2", "p4", 1))
	short := c.start("exec-a")
	c.submit(planSpec("train-2", "p2", 1))
	train := c.start("exec-a")
	c.started(short, 2*time.Minute)
	c.using(short, gib)
	c.started(train, 3*time.Minute)
	c.using(train, 2*gib)
	serve := c.submit(persistentStrong(planSpec("serve", "p3", 1)))
	quick := c.submit(planSpec("quick-2", "p3", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside work whose RAM is not known", r.Execution.ClientRequestID)
	}
	if w := c.wait(serve.ID); w.Reason != "ram_unknown" || !strings.Contains(w.Message, "expected to start in about 7 min") {
		t.Fatalf("serve waits for %+v", w)
	}
	if w := c.wait(quick.ID); !strings.Contains(w.Message, "expected to start in about 4h57m") {
		t.Fatalf("quick, whose GPU serve takes for good when train's RAM settles, waits for %+v", w)
	}
}

func TestNothingIsKilledForWaitingWorkThatWorkAheadOfItWithRAMNotKnownYetWouldHoldOffTheNode(t *testing.T) {
	c := newPlanCluster(t)
	c.store.SetSchedulingPolicy(SchedulingPolicy{RAMSettle: 10 * time.Minute})
	c.node("a", 2, 16000, 64, 500)
	c.ranHolding(persistent(planSpec("serve", "p1", 1)), 8*gib)
	c.ranHolding(planSpec("waiter", "p2", 1), gib)
	c.submit(persistent(planSpec("serve", "p1", 1)))
	serve := c.start("exec-a")
	c.started(serve, 11*time.Minute)
	c.using(serve, 8*gib)
	ahead := c.submit(planSpec("ahead", "p2", 1))
	if _, err := c.store.testExec(`UPDATE execution_requests SET submitted_at=$1 WHERE id=$2`, time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano), ahead.ID); err != nil {
		t.Fatal(err)
	}
	waiter := c.submit(planSpec("waiter", "p2", 1))
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 0 {
		t.Fatalf("killed %v (%v) for work that the work ahead of it, its RAM not known yet, would hold off the node for the settle time", asked, err)
	}
	first := c.start("exec-a")
	if first.Execution.ID != ahead.ID {
		t.Fatalf("started %s first", first.Execution.ClientRequestID)
	}
	c.using(first, 2*gib)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside work whose RAM is not known", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiter.ID); w.Reason != "ram_unknown" {
		t.Fatalf("waiter waits for %+v", w)
	}
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 0 {
		t.Fatalf("killed %v (%v) while the work ahead's RAM is not known", asked, err)
	}
	c.started(first, 11*time.Minute)
	c.using(first, 2*gib)
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 1 || asked[0] != serve.Attempt.ID {
		t.Fatalf("room once the work ahead's RAM is measured: %v %v", asked, err)
	}
}
