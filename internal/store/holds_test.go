package store

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestPlannerKillsNothingForWorkThatWouldStillWaitForCPU(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.submit(planSpec("train", "p1", 0, 14000, 8))
	c.start("exec-a")
	c.submit(persistent(planSpec("serve", "p2", 1, 1000, 4)))
	serve := c.start("exec-a")
	waiter := c.submit(planSpec("waiter", "p3", 1, 4000, 8))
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
	if w.Reason != "insufficient_cpu" || !strings.Contains(w.Message, "a: 4.0 CPU needed, 2.0 free even without p2/serve (persistent), so none is stopped for it") {
		t.Fatalf("waiter waits for %+v", w)
	}
}

func TestPlannerKeepsPersistentWorkOffRoomMadeForWorkStillWaiting(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.submit(persistent(planSpec("serve", "p1", 1, 1000, 4)))
	serve := c.start("exec-a")
	waiter := c.submit(planSpec("waiter", "p2", 1, 2000, 40))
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
	again := c.submit(persistent(planSpec("serve-again", "p1", 1, 1000, 4)))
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
	c.expectReserved("exec-a", again)
}

func TestPlannerHoldsNothingTheLeasesItWaitsForWillFree(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 20000, 31, 500)
	c.ran(planSpec("mix-1", "neo", 0, 1000, 1), time.Hour)
	c.ran(planSpec("teach-1", "ja", 0, 1000, 1), 6*time.Hour)
	c.submit(planSpec("mix-2", "neo", 1, 16000, 19))
	c.started(c.start("exec-a"), 15*time.Minute)
	head := c.submit(planSpec("mix-3", "neo", 1, 16000, 15))
	teach := c.submit(planSpec("teach-2", "ja", 1, 4000, 12))
	c.expectReserved("exec-a", teach)
	w := c.wait(head.ID)
	if !strings.Contains(w.Message, "16.0 CPU needed, 4.0 free") || !strings.Contains(w.Message, "15.0 GiB ram needed, 12.0 GiB free") || !strings.Contains(w.Message, "expected to start in about 45 min") {
		t.Fatalf("head waits for %+v", w)
	}
}

func TestPlannerStillHoldsWhatTheLeasesItWaitsForLeaveShort(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 20000, 64, 500)
	c.ran(planSpec("one-1", "p1", 0, 1000, 1), time.Hour)
	c.ran(planSpec("teach-1", "ja", 0, 1000, 1), 6*time.Hour)
	c.submit(planSpec("one-2", "p1", 1, 2000, 4))
	c.started(c.start("exec-a"), 15*time.Minute)
	head := c.submit(planSpec("two", "p2", 2, 2000, 4))
	teach := c.submit(planSpec("teach-2", "ja", 1, 2000, 4))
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
	if err := store.killPersistent(ctx, first.Attempt.ID, first.Execution.ID, roomFor+"exe_waiting (p/train)"); err != nil {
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
	c.ran(planSpec("train-0", "p", 0, 1000, 1), time.Hour)
	c.submit(planSpec("train-1", "p", 1, 1000, 1))
	c.started(c.start("exec-a"), 30*time.Minute)
	var waiting []ExecutionRequest
	for _, name := range []string{"train-2", "train-3", "train-4"} {
		waiting = append(waiting, c.submit(planSpec(name, "p", 1, 1000, 1)))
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

func TestPlannerKillsNothingForRAMAJustStartedServerDoesNotHoldYet(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 31, 500)
	c.submit(planSpec("train", "p1", 1, 4000, 19))
	train := c.start("exec-a")
	used := 10 * gib
	if err := c.store.RecordAttemptUsage(c.ctx, train.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	c.submit(persistent(planSpec("serve", "p2", 1, 4000, 8)))
	serve := c.start("exec-a")
	c.observe("a-ram", 31*gib, 15*gib)
	waiter := c.submit(planSpec("check", "p3", 0, 4000, 10))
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
	c.ran(planSpec("mix-0", "neo", 0, 1000, 1), time.Hour)
	c.submit(planSpec("mix-1", "neo", 1, 16000, 19))
	c.started(c.start("exec-a"), 20*time.Minute)
	var arms []ExecutionRequest
	for _, name := range []string{"arm-2", "arm-3", "arm-4"} {
		arm := planSpec(name, "fresh", 1, 16000, 19)
		arm.Argv = []string{"new-kind", name}
		arms = append(arms, c.submit(arm))
		time.Sleep(2 * time.Millisecond)
	}
	small := planSpec("small", "ja", 1, 3000, 5)
	small.Argv = []string{"other-kind", "small"}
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
	c.submit(planSpec("busy", "p1", 0, 14000, 8))
	c.start("exec-a")
	big := c.submit(planSpec("big", "p2", 1, 16000, 8))
	late := c.submit(planSpec("late", "p3", 1, 2000, 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	w := c.wait(late.ID)
	if !strings.Contains(w.Message, "held for p2/big, ahead of this one") || !strings.Contains(w.Message, "(2.0 CPU held for p2/big)") {
		t.Fatalf("late waits for %+v (big %+v)", w, c.wait(big.ID))
	}
}
