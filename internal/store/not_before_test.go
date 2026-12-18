package store

import (
	"strings"
	"testing"
	"time"
)

func at(d time.Duration) string { return time.Now().Add(d).Format(time.RFC3339) }

func TestPlannerAdmitsNothingAndHoldsNothingLongBeforeNotBefore(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	spec := planSpec("predict", "example-llm", 1)
	spec.NotBefore = at(3 * time.Hour)
	predict := c.submit(spec)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s before its not_before", r.Execution.ClientRequestID)
	}
	if w := c.wait(predict.ID); w.Reason != "not_before" || !strings.Contains(w.Message, "nothing is held for it before") {
		t.Fatalf("predict waits for %+v", w)
	}
	fresh := c.submit(planSpec("fresh", "p4", 1))
	c.expectReserved("exec-a", fresh)
}

func TestPlannerHoldsForANearNotBefore(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(planSpec("eval-1", "p3", 0), 10*time.Minute)
	c.ran(planSpec("long-1", "p3", 0), 5*time.Hour)
	spec := planSpec("predict", "example-llm", 1)
	spec.NotBefore = at(time.Hour)
	predict := c.submit(spec)
	long := c.submit(planSpec("long-2", "p3", 1))
	fresh := c.submit(planSpec("fresh", "p4", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into the hold of predict", r.Execution.ClientRequestID)
	}
	if w := c.wait(predict.ID); w.Reason != "not_before" || w.NodeID == nil || *w.NodeID != "a" || !strings.Contains(w.Message, "is held for it") {
		t.Fatalf("predict waits for %+v", w)
	}
	for _, e := range []ExecutionRequest{long, fresh} {
		if w := c.wait(e.ID); w.Reason != "held_for_earlier" {
			t.Fatalf("%s waits for %+v", e.ClientRequestID, w)
		}
	}
	eval := c.submit(planSpec("eval-2", "p3", 1))
	c.expectReserved("exec-a", eval)

	c2 := newPlanCluster(t)
	c2.node("a", 1, 16000, 64, 500)
	past := planSpec("predict", "example-llm", 1)
	past.NotBefore = at(-time.Hour)
	c2.expectReserved("exec-a", c2.submit(past))
}

func TestPlannerOrdersByDeadline(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	early := c.submit(planSpec("early", "p1", 1))
	late := planSpec("late", "p2", 1)
	late.StartBy = at(10 * time.Hour)
	soon := planSpec("soon", "p3", 1)
	soon.StartBy = at(time.Hour)
	lateExecution, soonExecution := c.submit(late), c.submit(soon)
	c.expectReserved("exec-a", soonExecution)
	_ = early
	_ = lateExecution

	c2 := newPlanCluster(t)
	c2.node("a", 1, 16000, 64, 500)
	c2.ran(planSpec("report-1", "p1", 0), 150*time.Minute)
	starting := planSpec("starting", "p2", 1)
	starting.StartBy = at(time.Hour)
	report := planSpec("report-2", "p1", 1)
	report.FinishBy = at(3 * time.Hour)
	c2.submit(starting)
	c2.expectReserved("exec-a", c2.submit(report))
}

func TestPlannerWaitSaysWhenADeadlineIsMissed(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(planSpec("job-1", "p1", 0), 2*time.Hour)
	c.submit(planSpec("running", "p0", 1))
	c.start("exec-a")
	missed := planSpec("missed", "p2", 1)
	missed.StartBy = at(-time.Minute)
	ending := planSpec("job-2", "p1", 1)
	ending.FinishBy = at(time.Hour)
	missedExecution, endingExecution := c.submit(missed), c.submit(ending)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on a leased GPU", r.Execution.ClientRequestID)
	}
	if w := c.wait(missedExecution.ID); !strings.Contains(w.Message, "its start_by") || !strings.Contains(w.Message, "has passed") {
		t.Fatalf("missed waits for %+v", w)
	}
	if w := c.wait(endingExecution.ID); !strings.Contains(w.Message, "expected to end after its finish_by") {
		t.Fatalf("job-2 waits for %+v", w)
	}
}

func TestPlannerHoldsForANotBeforeWhereItWillFit(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	c.node("b", 2, 16000, 64, 500)
	for _, name := range []string{"busy-1", "busy-2"} {
		c.submit(planSpec(name, "p1", 1))
		c.start("exec-a")
	}
	spec := planSpec("predict", "example-llm", 1)
	spec.NotBefore = at(time.Hour)
	predict := c.submit(spec)
	fresh := c.submit(planSpec("fresh", "p4", 2))
	if r := c.reserve("exec-b"); r != nil {
		t.Fatalf("exec-b reserved %s into the hold of predict", r.Execution.ClientRequestID)
	}
	if w := c.wait(predict.ID); w.NodeID == nil || *w.NodeID != "b" || !strings.Contains(w.Message, "what it needs on b is held for it") {
		t.Fatalf("predict waits for %+v", w)
	}
	if w := c.wait(fresh.ID); w.Reason == "" {
		t.Fatalf("fresh does not wait")
	}
}

func TestPlannerSuspendsNothingForANotBeforeHold(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	c.submit(planSpec("victim", "p1", 1))
	c.start("exec-a")
	spec := planSpec("predict", "example-llm", 1)
	spec.NotBefore = at(time.Hour)
	c.submit(spec)
	c.submit(planSpec("mid", "p2", 1))
	commands, err := c.store.EnsureRoom(c.ctx, "exec-a")
	if err != nil || len(commands) != 0 {
		t.Fatalf("preemption for a not_before hold: %v %v", commands, err)
	}
}

func TestPlannerForgetsAStaleDeadline(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.submit(planSpec("running", "p0", 1))
	c.start("exec-a")
	first := c.submit(planSpec("first", "p1", 1))
	stale := planSpec("stale", "p2", 1)
	stale.StartBy = at(-48 * time.Hour)
	staleExecution := c.submit(stale)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on a leased GPU", r.Execution.ClientRequestID)
	}
	if w := c.wait(staleExecution.ID); strings.Contains(w.Message, "start_by") {
		t.Fatalf("stale waits for %+v", w)
	}
	if w := c.wait(first.ID); w.Reason != "gpu_leased" {
		t.Fatalf("first waits for %+v", w)
	}

	c2 := newPlanCluster(t)
	c2.node("a", 1, 16000, 64, 500)
	earlier := c2.submit(planSpec("earlier", "p1", 1))
	c2.submit(stale)
	c2.expectReserved("exec-a", earlier)
}

func TestANotBeforeHoldBesideWorkWhoseRAMIsNotKnownYetHoldsWhatItNeedsOnceThatSettles(t *testing.T) {
	c := newPlanCluster(t)
	c.store.SetSchedulingPolicy(SchedulingPolicy{RAMSettle: 10 * time.Minute})
	c.node("a", 2, 16000, 64, 500)
	c.ranHolding(planSpec("predict", "example-llm", 1), gib)
	c.ran(planSpec("train-1", "p2", 0), 5*time.Hour)
	c.ran(planSpec("long-1", "p3", 0), 2*time.Hour)
	c.submit(planSpec("train-2", "p2", 1))
	train := c.start("exec-a")
	c.started(train, 3*time.Minute)
	c.using(train, 2*gib)
	spec := planSpec("predict", "example-llm", 1)
	spec.NotBefore = at(30 * time.Minute)
	predict := c.submit(spec)
	long := c.submit(planSpec("long-2", "p3", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside work whose RAM is not known", r.Execution.ClientRequestID)
	}
	if w := c.wait(predict.ID); w.Reason != "not_before" || !strings.Contains(w.Message, "what it needs on a is held for it") {
		t.Fatalf("predict waits for %+v", w)
	}
	if w := c.wait(long.ID); !strings.Contains(w.Message, "expected to start in about 4h57m") {
		t.Fatalf("long, which would run into the GPU held for predict, waits for %+v", w)
	}
}
