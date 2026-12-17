package store

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestPlannerStillHoldsWhatTheLeasesItWaitsForLeaveShort(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 20000, 64, 500)
	c.ran(planSpec("one-1", "p1", 0), time.Hour)
	c.ran(planSpec("teach-1", "ja", 0), 6*time.Hour)
	c.submit(planSpec("one-2", "p1", 1))
	c.started(c.start("exec-a"), 15*time.Minute)
	head := c.submit(planSpec("two", "p2", 2))
	teach := c.submit(planSpec("teach-2", "ja", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into the GPU two needs beside one-2's", r.Execution.ClientRequestID)
	}
	if w := c.wait(teach.ID); w.Reason != "held_for_earlier" {
		t.Fatalf("teach-2 waits for %+v", w)
	}
	if w := c.wait(head.ID); w.Reason != "gpu_leased" {
		t.Fatalf("two waits for %+v", w)
	}
}

func TestATaskSaysWhoStoppedItsAttempt(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	persistentExecutions(t, store)
	first := startNextPersistent(t, store)
	if err := store.killPersistent(ctx, first.Attempt.ID, first.Execution.ID, yieldForRoom, roomFor+"exe_waiting (p/train)", ""); err != nil {
		t.Fatal(err)
	}
	detail, err := store.GetTaskDetail(ctx, "infer", "serve")
	if err != nil {
		t.Fatal(err)
	}
	var stopped []string
	for _, e := range detail.Executions {
		for _, a := range e.Attempts {
			stopped = append(stopped, a.StoppedBy)
		}
	}
	if len(stopped) != 1 || stopped[0] != "Kairo, room for exe_waiting (p/train)" {
		t.Fatalf("stopped by %q", stopped)
	}
}

func TestWaitersForOneDeviceAreExpectedToStartOneAfterAnother(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(planSpec("train-0", "p", 0), time.Hour)
	c.submit(planSpec("train-1", "p", 1))
	c.started(c.start("exec-a"), 30*time.Minute)
	var waiting []ExecutionRequest
	for _, name := range []string{"train-2", "train-3", "train-4"} {
		waiting = append(waiting, c.submit(planSpec(name, "p", 1)))
		time.Sleep(2 * time.Millisecond)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	for i, want := range []string{"about 30 min", "about 1h30m", "about 2h30m"} {
		if w := c.wait(waiting[i].ID); !strings.Contains(w.Message, "expected to start in "+want) {
			t.Fatalf("%s waits for %+v, want %s", waiting[i].ClientRequestID, w, want)
		}
	}
}

func TestPlannerKillsNothingForWorkThatWouldStillWaitForRAM(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ranHolding(planSpec("train", "p1", 0), 48*gib)
	c.ranHolding(persistent(planSpec("serve", "p2", 1)), 4*gib)
	c.ranHolding(planSpec("waiter", "p3", 1), 14*gib)
	c.submit(planSpec("train", "p1", 0))
	c.start("exec-a")
	c.submit(persistent(planSpec("serve", "p2", 1)))
	serve := c.start("exec-a")
	waiter := c.submit(planSpec("waiter", "p3", 1))
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 0 {
		t.Fatalf("room: %v %v", asked, err)
	}
	if _, kills := stopsAsked(t, c.store, serve.Attempt.ID); kills != 0 {
		t.Fatalf("serve killed %d times", kills)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	w := c.wait(waiter.ID)
	if w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "a: 18.0 GiB ram needed (the most runs like it used, and a margin), 16.0 GiB free even without p2/serve (persistent), so none is stopped for it") {
		t.Fatalf("waiter waits for %+v", w)
	}
}

func TestPlannerKeepsPersistentWorkOffRoomMadeForWorkStillWaiting(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ranHolding(persistent(planSpec("serve", "p1", 1)), 4*gib)
	c.ranHolding(planSpec("waiter", "p2", 1), 40*gib)
	c.submit(persistent(planSpec("serve", "p1", 1)))
	serve := c.start("exec-a")
	waiter := c.submit(planSpec("waiter", "p2", 1))
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 1 {
		t.Fatalf("room: %v %v", asked, err)
	}
	epoch := serve.Lease.CoordinationEpoch
	if err := c.store.MarkQuarantineTerminated(c.ctx, serve.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.store.RecordTerminal(c.ctx, serve.Attempt.ID, serve.Lease.ID, epoch, 143, ""); err != nil {
		t.Fatal(err)
	}
	c.observe("gpu-GPU-a-0", 24*gib, 23*gib)
	if err := c.store.FinalizeQuiescence(c.ctx, serve.Attempt.ID, serve.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	c.observe("a-ram", 64*gib, 30*gib)
	again := c.submit(persistent(planSpec("serve-again", "p1", 1)))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on the room made for waiter", r.Execution.ClientRequestID)
	}
	if w := c.wait(again.ID); w.Reason != "room_made" || !strings.Contains(w.Message, "a: persistent work there was killed for finite work") {
		t.Fatalf("serve-again waits for %+v", w)
	}
	if w := c.wait(waiter.ID); w.Reason != "insufficient_ram" {
		t.Fatalf("waiter waits for %+v", w)
	}
	if _, err := c.store.testExec(`UPDATE yield_terminations SET requested_at=$1`, time.Now().UTC().Add(-3*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE attempts SET quiesced_at=$1 WHERE id=$2`, time.Now().UTC().Add(-3*time.Minute).Format(time.RFC3339Nano), serve.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", again)
}

func roomMadeAndKept(t *testing.T) (*planCluster, ExecutionRequest, ExecutionRequest, string) {
	t.Helper()
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ranHolding(persistent(planSpec("serve", "p1", 1)), 4*gib)
	c.ranHolding(planSpec("waiter", "p2", 1), 40*gib)
	c.submit(persistent(planSpec("serve", "p1", 1)))
	serve := c.start("exec-a")
	waiter := c.submit(planSpec("waiter", "p2", 1))
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 1 {
		t.Fatalf("room: %v %v", asked, err)
	}
	epoch := serve.Lease.CoordinationEpoch
	if err := c.store.MarkQuarantineTerminated(c.ctx, serve.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.store.RecordTerminal(c.ctx, serve.Attempt.ID, serve.Lease.ID, epoch, 143, ""); err != nil {
		t.Fatal(err)
	}
	c.observe("gpu-GPU-a-0", 24*gib, 23*gib)
	if err := c.store.FinalizeQuiescence(c.ctx, serve.Attempt.ID, serve.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	c.observe("a-ram", 64*gib, 30*gib)
	ago := func(d time.Duration) string { return time.Now().UTC().Add(-d).Format(time.RFC3339Nano) }
	if _, err := c.store.testExec(`UPDATE yield_terminations SET requested_at=$1`, ago(3*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE attempts SET quiesced_at=$1 WHERE id=$2`, ago(time.Minute), serve.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	again := c.submit(persistent(planSpec("serve-again", "p1", 1)))
	return c, waiter, again, serve.Attempt.ID
}

func TestPlannerKeepsPersistentWorkOffRoomMadeUntilAWhileAfterItsVictimQuiesced(t *testing.T) {
	c, _, again, _ := roomMadeAndKept(t)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on room made 3 min ago whose victim quiesced a minute ago", r.Execution.ClientRequestID)
	}
	if w := c.wait(again.ID); w.Reason != "room_made" || !strings.Contains(w.Message, "or once that work no longer waits there") {
		t.Fatalf("serve-again waits for %+v", w)
	}
}

func TestPlannerKeepsPersistentWorkOffRoomMadeNoLongerThanItsCap(t *testing.T) {
	c, _, again, attempt := roomMadeAndKept(t)
	if _, err := c.store.testExec(`UPDATE yield_terminations SET requested_at=$1`, time.Now().UTC().Add(-roomMadeMax-time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE attempts SET quiesced_at=NULL WHERE id=$1`, attempt); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", again)
}

func TestPlannerLetsPersistentWorkBackOnRoomMadeForWorkThatWaitsElsewhereNow(t *testing.T) {
	c, waiter, again, _ := roomMadeAndKept(t)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on room made for work waiting there", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiter.ID); w.NodeID == nil || *w.NodeID != "a" {
		t.Fatalf("waiter waits for %+v", w)
	}
	if result, err := c.store.testExec(`UPDATE admission_waits SET node_id='b' WHERE execution_id=$1`, waiter.ID); err != nil {
		t.Fatal(err)
	} else if n, _ := result.RowsAffected(); n != 1 {
		t.Fatalf("%d waits of the waiter", n)
	}
	c.expectReserved("exec-a", again)
}

func TestPlannerHoldsNothingTheLeasesItWaitsForWillFree(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 20000, 31, 500)
	c.ranTook(planSpec("mix-1", "neo", 0), time.Hour, 16*gib)
	c.ranTook(planSpec("teach-1", "ja", 0), 6*time.Hour, 7*gib)
	c.submit(planSpec("mix-2", "neo", 1))
	c.started(c.start("exec-a"), 15*time.Minute)
	head := c.submit(planSpec("mix-3", "neo", 1))
	teach := c.submit(planSpec("teach-2", "ja", 1))
	c.expectReserved("exec-a", teach)
	w := c.wait(head.ID)
	if !strings.Contains(w.Message, "20.5 GiB ram needed (the most runs like it used, and a margin), 15.0 GiB free") || !strings.Contains(w.Message, "expected to start in about 45 min") {
		t.Fatalf("head waits for %+v", w)
	}
}

func TestPlannerKillsNothingForRAMAJustStartedServerDoesNotHoldYet(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 31, 500)
	c.ranHolding(planSpec("train", "p1", 1), 19*gib)
	c.ranHolding(persistent(planSpec("serve", "p2", 1)), 8*gib)
	c.ranHolding(planSpec("check", "p3", 0), 8*gib)
	c.submit(planSpec("train", "p1", 1))
	train := c.start("exec-a")
	used := 10 * gib
	if err := c.store.RecordAttemptUsage(c.ctx, train.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	c.submit(persistent(planSpec("serve", "p2", 1)))
	serve := c.start("exec-a")
	c.observe("a-ram", 31*gib, 15*gib)
	waiter := c.submit(planSpec("check", "p3", 0))
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 0 {
		t.Fatalf("room: %v %v", asked, err)
	}
	if _, kills := stopsAsked(t, c.store, serve.Attempt.ID); kills != 0 {
		t.Fatalf("serve killed %d times", kills)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiter.ID); w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "even without p2/serve (persistent), so none is stopped for it") {
		t.Fatalf("check waits for %+v", w)
	}
}

func TestWaitersWithoutEstimatesLeaveAFreeDeviceToWorkThatFits(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 20000, 31, 500)
	small := planSpec("small", "ja", 1)
	small.Argv = []string{"other-kind", "small"}
	before := small
	before.ClientRequestID, before.Scope.Task = "small-before", "small-before"
	c.ranTook(before, 3*time.Hour, 256<<20)
	c.ranTook(planSpec("mix-0", "neo", 0), time.Hour, 19*gib)
	c.submit(planSpec("mix-1", "neo", 1))
	c.started(c.start("exec-a"), 20*time.Minute)
	c.observe("a-ram", 31*gib, 19*gib+900<<20)
	var arms []ExecutionRequest
	for _, name := range []string{"arm-2", "arm-3", "arm-4"} {
		arm := planSpec(name, "fresh", 1)
		arm.Argv = []string{"new-kind", name}
		arms = append(arms, c.submit(arm))
		time.Sleep(2 * time.Millisecond)
	}
	smallRun := c.submit(small)
	c.expectReserved("exec-a", smallRun)
	for _, arm := range arms {
		if w := c.wait(arm.ID); !strings.Contains(w.Message, "expected to start in about") {
			t.Fatalf("%s waits for %+v", arm.ClientRequestID, w)
		}
	}
}

func TestAWaitNamesWhatHoldsWhatItLacks(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ranHolding(planSpec("big", "p2", 1), 12*gib)
	c.ranHolding(planSpec("late", "p3", 1), gib)
	c.submit(planSpec("busy", "p1", 0))
	busy := c.start("exec-a")
	used := 52 * gib
	if err := c.store.RecordAttemptUsage(c.ctx, busy.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	big := c.submit(planSpec("big", "p2", 1))
	late := c.submit(planSpec("late", "p3", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	w := c.wait(late.ID)
	if !strings.Contains(w.Message, "held for p2/big, ahead of this one") || !strings.Contains(w.Message, "GiB held for p2/big)") {
		t.Fatalf("late waits for %+v (big %+v)", w, c.wait(big.ID))
	}
}
