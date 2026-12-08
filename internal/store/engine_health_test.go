package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func startedNowhere(t *testing.T, store *Store, launch *Launch) string {
	t.Helper()
	ctx := context.Background()
	epoch := launch.Lease.CoordinationEpoch
	if err := store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 127, NotStartedSignal); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err := store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	return projectTasks(t, store, "orchestrated")["train"].State
}

func TestATaskWhoseContainerNeverStartedRunsAgainTwiceInARow(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failureProject(t, store, "")
	for i := 1; i <= launchRestartsInARow; i++ {
		if state := startedNowhere(t, store, train); state == "failed" {
			t.Fatalf("failed when its container did not start (%d)", i)
		}
		if got := trainExecutions(t, store); got[0].reason != "launch_restart" || len(got) != i+1 {
			t.Fatalf("executions %+v", got)
		}
		train = launchNext(t, store)
	}
	if state := startedNowhere(t, store, train); state != "failed" {
		t.Fatalf("train %s after its container did not start %d times in a row", state, launchRestartsInARow+1)
	}
}

func TestAContinuationWhoseContainerNeverStartedContinuesFromTheSameCheckpoint(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failureProject(t, store, "2")
	run := train.RunID
	publishCheckpoint(t, store, train, "/srv/ckpt/step-200")
	finishLaunch(t, store, train, 1)
	if state := projectTasks(t, store, "orchestrated")["train"].State; state == "failed" {
		t.Fatal("failed past a checkpoint")
	}
	second := launchNext(t, store)
	if state := startedNowhere(t, store, second); state == "failed" {
		t.Fatal("failed when its container did not start")
	}
	got := trainExecutions(t, store)
	if got[0].reason != "failure_continuation" || got[0].continuation != "/srv/ckpt/step-200" {
		t.Fatalf("executions %+v", got)
	}
	third := launchNext(t, store)
	if third.Execution.InputContinuationRef == nil || *third.Execution.InputContinuationRef != "/srv/ckpt/step-200" || third.RunID != run {
		t.Fatalf("continuation %v in run %s, want the checkpoint in run %s", third.Execution.InputContinuationRef, third.RunID, run)
	}
}

func TestAFailingContainerEngineKeepsWorkOffItsNodeAndSaysSo(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.node("b", 1, 16000, 64, 500)
	c.submit(planSpec("long", "p1", 1))
	c.start("exec-a")
	if err := c.store.RecordEngineHealth(c.ctx, "exec-b", "wslc volume: read-only file system"); err != nil {
		t.Fatal(err)
	}
	if err := c.store.RecordEngineHealth(c.ctx, "exec-b", "wslc volume: read-only file system"); err != nil {
		t.Fatal(err)
	}
	job := c.submit(planSpec("job", "p2", 1))
	if r := c.reserve("exec-b"); r != nil {
		t.Fatalf("reserved %s where the engine fails", r.Execution.ClientRequestID)
	}
	if w := c.wait(job.ID); w.Reason != "gpu_leased" || !strings.Contains(w.Message, "; b is passed over (its container engine fails: wslc volume: read-only file system)") {
		t.Fatalf("job waits for %+v", w)
	}
	alerts, err := c.store.ControlAlerts(c.ctx)
	if err != nil || len(alerts) != 1 || alerts[0].Kind != AlertContainerEngine || alerts[0].NodeID != "b" || !strings.Contains(alerts[0].Message, "executor exec-b fails") {
		t.Fatalf("alerts %+v %v", alerts, err)
	}
	var events int
	_ = c.store.db.QueryRow(`SELECT COUNT(*) FROM coordination_events WHERE event_type='container_engine_failing'`).Scan(&events)
	if events != 1 {
		t.Fatalf("failing events %d", events)
	}
	if err := c.store.RecordEngineHealth(c.ctx, "exec-b", ""); err != nil {
		t.Fatal(err)
	}
	if alerts, _ = c.store.ControlAlerts(c.ctx); len(alerts) != 0 {
		t.Fatalf("alerts after it works again %+v", alerts)
	}
	c.expectReserved("exec-b", job)
	if err := c.store.RecordEngineHealth(c.ctx, "nowhere", "x"); err != ErrNotFound {
		t.Fatalf("an unknown executor: %v", err)
	}
}

func TestAFailingEngineOfOneExecutorLeavesTheOthersOnItsNodeToWork(t *testing.T) {
	c := newPlanCluster(t)
	c.node("b", 1, 16000, 64, 500)
	if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-b2", NodeID: "b", Kind: "linux", Attributes: json.RawMessage(`{"site":"b","pool":"all"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := c.store.RecordEngineHealth(c.ctx, "exec-b", "wslc volume: read-only file system"); err != nil {
		t.Fatal(err)
	}
	job := c.submit(planSpec("job", "p2", 1))
	if r := c.reserve("exec-b"); r != nil {
		t.Fatalf("reserved %s on the executor whose engine fails", r.Execution.ClientRequestID)
	}
	if w := c.wait(job.ID); w.Reason != "awaiting_executor" || !strings.Contains(w.Message, "exec-b2") {
		t.Fatalf("job waits for %+v", w)
	}
	c.expectReserved("exec-b2", job)
}

func TestAWaitSaysWhatEachOtherNodeLacksNow(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.node("b", 1, 16000, 64, 500)
	c.ranHolding(planSpec("check", "p3", 1), 9*gib)
	c.submit(planSpec("long", "p1", 1))
	c.start("exec-a")
	resident := planSpec("resident", "p2", 0)
	resident.ExecutorSelector = json.RawMessage(`{"labels":{"pool":"all"},"node":"b"}`)
	c.submit(resident)
	held := 60 * gib
	if err := c.store.RecordAttemptUsage(c.ctx, c.start("exec-b").Attempt.ID, AttemptUsage{RAMBytes: &held}); err != nil {
		t.Fatal(err)
	}
	job := c.submit(planSpec("check", "p3", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	w := c.wait(job.ID)
	if !strings.Contains(w.Message, "b: 11.8 GiB ram needed (the most runs like it used, and a margin), 4.0 GiB free") || !strings.Contains(w.Message, "a: 1 GPU(s) needed") {
		t.Fatalf("job waits for %+v", w)
	}
}

func pinned(spec ExecutionSpec, node string) ExecutionSpec {
	spec.ExecutorSelector = json.RawMessage(`{"labels":{"pool":"all"},"node":"` + node + `"}`)
	return spec
}

func TestAWaiterIsAimedAtTheNodeWhereItWouldStartFirst(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.node("b", 1, 16000, 64, 500)
	c.ran(planSpec("long-1", "p1", 0), 7*time.Hour)
	c.ran(planSpec("short-1", "p2", 0), 10*time.Minute)
	c.submit(pinned(planSpec("long-2", "p1", 1), "a"))
	c.started(c.start("exec-a"), 0)
	c.submit(pinned(planSpec("short-2", "p2", 1), "b"))
	c.started(c.start("exec-b"), 0)
	job := c.submit(planSpec("job", "p3", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(job.ID); w.NodeID == nil || *w.NodeID != "b" || !strings.Contains(w.Message, "expected to start in about 10 min") {
		t.Fatalf("job waits for %+v", w)
	}
}

func TestRoomIsMadeOnAnotherNodeWhenTheFirstHasNothingToStop(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.node("b", 1, 16000, 64, 500)
	c.submit(pinned(planSpec("train", "p1", 1), "a"))
	c.start("exec-a")
	c.submit(pinned(persistent(planSpec("serve", "p2", 1)), "b"))
	serve := c.start("exec-b")
	c.submit(planSpec("job", "p3", 1))
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 1 || asked[0] != serve.Attempt.ID {
		t.Fatalf("room: %v %v", asked, err)
	}
}
