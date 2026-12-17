package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

const persistentStrongManifest = `schema_version = 1
[project]
name = "infer"
[[tasks]]
name = "serve"
queue = "serve"
depends_on = []
policy = "PersistentStrong@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "serve.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
`

func persistentStrong(spec ExecutionSpec) ExecutionSpec {
	spec.Persistent, spec.PersistentStrong, spec.Checkpointable, spec.Preemptible = true, true, false, false
	return spec
}

func TestAStrongPersistentTaskRestartsAndRefusesExternalDependents(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentStrongManifest)); err != nil {
		t.Fatal(err)
	}
	if reasons, _, _ := persistentExecutions(t, store); len(reasons) != 1 || reasons[0] != "initial" {
		t.Fatalf("executions %v", reasons)
	}
	first := startNextPersistent(t, store)
	if !first.Execution.Persistent || !first.Execution.PersistentStrong {
		t.Fatalf("execution flags: %+v", first.Execution)
	}
	if err := store.killPersistent(ctx, first.Attempt.ID, first.Execution.ID, "", "test", ""); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkQuarantineTerminated(ctx, first.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	endPersistent(t, store, first, 143)
	if reasons, _, _ := persistentExecutions(t, store); len(reasons) != 2 || reasons[1] != "persistent_restart" {
		t.Fatalf("after a kill: %v", reasons)
	}
	second := startNextPersistent(t, store)
	endPersistent(t, store, second, 1)
	reasons, state, result := persistentExecutions(t, store)
	if len(reasons) != 2 || state != "pending" || !strings.Contains(result, "started again from") {
		t.Fatalf("right after it ended by itself: %v %s %s", reasons, state, result)
	}
	if _, err := store.testExec(`UPDATE execution_requests SET terminal_at=$1 WHERE id=$2`, time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano), second.Execution.ID); err != nil {
		t.Fatal(err)
	}
	if reasons, _, _ := persistentExecutions(t, store); len(reasons) != 3 || reasons[2] != "persistent_restart" {
		t.Fatalf("after the delay: %v", reasons)
	}

	dependent := projectSpec(t, `schema_version = 1
[project]
name = "infer"
[[tasks]]
name = "eval"
queue = "eval"
depends_on = ["serve"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "eval.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2" }
`)
	if _, err := store.ApplyProject(ctx, dependent); err == nil || !strings.Contains(err.Error(), "PersistentStrong@v1") {
		t.Fatalf("cross-file dependent on strong persistent task: %v", err)
	}
}

func TestWeakPersistentExecutionDigestIsUnchanged(t *testing.T) {
	weak := persistent(planSpec("serve", "infer", 1))
	_, weakJSON, weakDigest, err := normalizeExecutionSpec(weak)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(weakJSON), "PersistentStrong") {
		t.Fatalf("weak persistent digest JSON changed: %s", weakJSON)
	}
	strong := weak
	strong.Persistent = false
	strong.PersistentStrong = true
	normStrong, strongJSON, strongDigest, err := normalizeExecutionSpec(strong)
	if err != nil {
		t.Fatal(err)
	}
	if !normStrong.Persistent || !normStrong.PersistentStrong {
		t.Fatalf("normalized strong spec: %+v", normStrong)
	}
	if !strings.Contains(string(strongJSON), `"PersistentStrong":true`) || weakDigest == strongDigest {
		t.Fatalf("strong digest JSON %s (weak=%s, strong=%s)", strongJSON, weakDigest, strongDigest)
	}
}

func TestRoomNeverKillsAStrongPersistentExecution(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ranHolding(planSpec("urgent", "p2", 0), 38*gib)
	c.submit(persistentStrong(planSpec("serve", "infer", 1)))
	serve := c.start("exec-a")
	used := int64(20 * gib)
	if err := c.store.RecordAttemptUsage(c.ctx, serve.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	c.observe("a-ram", 64*gib, 40*gib)

	finite := c.submit(planSpec("train", "p1", 1))
	deadlineSpec := planSpec("urgent", "p2", 0)
	deadlineSpec.StartBy = time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339)
	urgent := c.submit(deadlineSpec)
	otherStrong := c.submit(persistentStrong(planSpec("serve-2", "infer", 1)))

	if asked, err := c.store.EnsureRoomAll(c.ctx); err != nil || len(asked) != 0 {
		t.Fatalf("room killed strong persistent: %v %v", asked, err)
	}
	if suspends, kills := stopsAsked(t, c.store, serve.Attempt.ID); suspends != 0 || kills != 0 {
		t.Fatalf("suspends %d, kills %d", suspends, kills)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s while strong persistent holds the node", r.Execution.ClientRequestID)
	}
	if w := c.wait(finite.ID); w.Reason != "gpu_leased" || !strings.Contains(w.Message, "infer/serve (strong persistent)") {
		t.Fatalf("finite wait: %+v", w)
	}
	if w := c.wait(urgent.ID); w.Reason != "insufficient_ram" {
		t.Fatalf("urgent wait: %+v", w)
	}
	if w := c.wait(otherStrong.ID); w.Reason != "gpu_leased" || !strings.Contains(w.Message, "infer/serve (strong persistent)") {
		t.Fatalf("other strong wait: %+v", w)
	}
}

func TestAStrongPersistentWaiterMakesRoomFromWeakPersistentAndBench(t *testing.T) {
	t.Run("weak persistent victim and room_made", func(t *testing.T) {
		c := newPlanCluster(t)
		c.node("a", 0, 16000, 64, 500)
		c.ranHolding(persistentStrong(planSpec("router", "infer", 0)), 6*gib)
		c.submit(persistent(planSpec("weak-bg", "bg", 0)))
		weak := c.start("exec-a")
		used := int64(60 * gib)
		if err := c.store.RecordAttemptUsage(c.ctx, weak.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
			t.Fatal(err)
		}
		c.observe("a-ram", 64*gib, 4*gib)

		strong := c.submit(persistentStrong(planSpec("router", "infer", 0)))
		asked, err := c.store.EnsureRoom(c.ctx, "exec-a")
		if err != nil || len(asked) != 1 || asked[0] != weak.Attempt.ID {
			t.Fatalf("room for strong persistent: %v %v", asked, err)
		}
		epoch := weak.Lease.CoordinationEpoch
		if err := c.store.MarkQuarantineTerminated(c.ctx, weak.Attempt.ID); err != nil {
			t.Fatal(err)
		}
		if err := c.store.RecordTerminal(c.ctx, weak.Attempt.ID, weak.Lease.ID, epoch, 143, ""); err != nil {
			t.Fatal(err)
		}
		if err := c.store.FinalizeQuiescence(c.ctx, weak.Attempt.ID, weak.Lease.ID, epoch); err != nil {
			t.Fatal(err)
		}
		c.observe("a-ram", 64*gib, 6*gib)
		weakAgain := c.submit(persistent(planSpec("weak-again", "bg", 0)))
		if r := c.reserve("exec-a"); r != nil {
			t.Fatalf("weak persistent retook room before strong waiter: %s", r.Execution.ClientRequestID)
		}
		if w := c.wait(weakAgain.ID); w.Reason != "room_made" || !strings.Contains(w.Message, "killed for strong persistent work") {
			t.Fatalf("weak-again wait: %+v", w)
		}
		c.observe("a-ram", 64*gib, 64*gib)
		c.expectReserved("exec-a", strong)
	})

	t.Run("hardware bench victim", func(t *testing.T) {
		c := newPlanCluster(t)
		c.node("a", 1, 16000, 64, 500)
		benchSpec := planSpec("bnc_gpu", BenchProject, 1)
		benchSpec.Scope = ScopePath{Project: BenchProject, Queue: BenchQueue, Task: "bnc_gpu"}
		c.submit(benchSpec)
		bench := c.start("exec-a")

		strong := c.submit(persistentStrong(planSpec("serve", "infer", 1)))
		asked, err := c.store.EnsureRoom(c.ctx, "exec-a")
		if err != nil || len(asked) != 1 {
			t.Fatalf("room against bench: %v %v", asked, err)
		}
		var reason string
		if err := c.store.db.QueryRow(`SELECT reason FROM commands WHERE id=$1`, asked[0]).Scan(&reason); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(reason, "strong persistent execution waiting for its device: "+strong.ID) {
			t.Fatalf("bench suspend reason %q, want %s", reason, strong.ID)
		}
		if suspends, kills := stopsAsked(t, c.store, bench.Attempt.ID); suspends != 1 || kills != 0 {
			t.Fatalf("suspends %d, kills %d", suspends, kills)
		}
	})
}

func TestPlannerOrdersStrongPersistentAndHoldsResourcesAgainstBatchStarvation(t *testing.T) {
	t.Run("order: deadline finite, strong persistent, normal finite, bench, weak persistent", func(t *testing.T) {
		c := newPlanCluster(t)
		c.node("a", 1, 16000, 64, 500)
		weak := c.submit(persistent(planSpec("weak", "p1", 1)))
		benchSpec := planSpec("bnc", BenchProject, 1)
		benchSpec.Scope = ScopePath{Project: BenchProject, Queue: BenchQueue, Task: "bnc"}
		bench := c.submit(benchSpec)
		finite := c.submit(planSpec("batch", "p2", 1))
		strong := c.submit(persistentStrong(planSpec("serve", "infer", 1)))
		deadlineSpec := planSpec("deadline", "p3", 1)
		deadlineSpec.StartBy = time.Now().UTC().Add(30 * time.Minute).Format(time.RFC3339)
		deadline := c.submit(deadlineSpec)

		finish := func(want ExecutionRequest) {
			t.Helper()
			r := c.expectReserved("exec-a", want)
			if err := c.store.MarkLeasePrepared(c.ctx, r.Lease.ID, r.Lease.CoordinationEpoch); err != nil {
				t.Fatal(err)
			}
			launch, err := c.store.AuthorizeLaunch(c.ctx, r)
			if err != nil {
				t.Fatal(err)
			}
			if err = c.store.ActivateLaunch(c.ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 5000, "proc:5000:"+launch.Attempt.ID); err != nil {
				t.Fatal(err)
			}
			epoch := launch.Lease.CoordinationEpoch
			if err = c.store.RecordTerminal(c.ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 0, ""); err != nil {
				t.Fatal(err)
			}
			c.observe("gpu-GPU-a-0", 24*gib, 23*gib)
			if err = c.store.FinalizeQuiescence(c.ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
				t.Fatal(err)
			}
		}

		finish(deadline)
		finish(strong)
		finish(finite)
		finish(bench)
		finish(weak)
	})

	t.Run("waiting strong persistent holds free resources against smaller finite batch jobs", func(t *testing.T) {
		c := newPlanCluster(t)
		c.node("a", 1, 16000, 64, 500)
		c.ranTook(planSpec("run-0", "p1", 0), time.Hour, 18*gib)
		c.ranTook(planSpec("long-0", "p3", 0), 6*time.Hour, 15*gib)
		c.ranTook(planSpec("tiny-0", "p4", 0), 10*time.Minute, 9*gib)
		c.ranHolding(persistentStrong(planSpec("serve", "infer", 1)), 38*gib)
		c.submit(planSpec("run-1", "p1", 0))
		c.started(c.start("exec-a"), 15*time.Minute)

		strong := c.submit(persistentStrong(planSpec("serve", "infer", 1)))
		smallGPU := c.submit(planSpec("small-gpu", "p2", 1))
		longRAM := c.submit(planSpec("long-1", "p3", 0))
		tinyRAM := c.submit(planSpec("tiny-1", "p4", 0))

		c.expectReserved("exec-a", tinyRAM)
		if r := c.reserve("exec-a"); r != nil {
			t.Fatalf("reserved %s into strong persistent hold", r.Execution.ClientRequestID)
		}
		if w := c.wait(strong.ID); w.Reason != "insufficient_ram" {
			t.Fatalf("strong wait: %+v", w)
		}
		if w := c.wait(smallGPU.ID); w.Reason != "held_for_earlier" || !strings.Contains(w.Message, "infer/serve") {
			t.Fatalf("smallGPU wait: %+v", w)
		}
		if w := c.wait(longRAM.ID); w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "held for infer/serve") {
			t.Fatalf("longRAM wait: %+v", w)
		}
	})

	t.Run("finite waiters aim away from a node held by strong persistent work", func(t *testing.T) {
		c := newPlanCluster(t)
		c.node("a", 1, 16000, 64, 500)
		c.node("b", 1, 16000, 64, 500)
		c.submit(persistentStrong(planSpec("serve", "infer", 1)))
		c.start("exec-a")
		c.submit(planSpec("busy", "p1", 1))
		c.start("exec-b")

		gpuWaiter := c.submit(planSpec("gpu-waiter", "p2", 1))
		cpuOnA := c.submit(planSpec("cpu-on-a", "p3", 0))
		c.expectReserved("exec-a", cpuOnA)
		if w := c.wait(gpuWaiter.ID); w.NodeID == nil || *w.NodeID != "b" {
			t.Fatalf("gpuWaiter aimed at %+v, want node b", w)
		}
	})
}

func TestMemoryPressureSkipsStrongPersistentWork(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.submit(persistentStrong(planSpec("strong-serve", "infer", 0)))
	strong := c.start("exec-a")
	c.submit(persistent(planSpec("weak-serve", "bg", 0)))
	weak := c.start("exec-a")
	finite := c.submit(planSpec("train", "p1", 0))
	finiteLaunch := c.start("exec-a")

	now := time.Now()
	c.ramSeen("a", 2*gib, now.Add(-time.Minute), now)
	if n := c.reconcilePressure(); n != 1 {
		t.Fatalf("first pressure pass: %d", n)
	}
	if _, kills := stopsAsked(t, c.store, weak.Attempt.ID); kills != 1 {
		t.Fatalf("weak persistent not killed first: %d", kills)
	}
	if suspends, kills := stopsAsked(t, c.store, strong.Attempt.ID); suspends != 0 || kills != 0 {
		t.Fatalf("strong persistent touched on first pass: %d %d", suspends, kills)
	}

	ended := time.Now()
	if err := c.store.MarkQuarantineTerminated(c.ctx, weak.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE attempts SET state='exited',exited_at=$1 WHERE id=$2`, ended.UTC().Format(time.RFC3339Nano), weak.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	c.ramSeen("a", 2*gib, now.Add(-time.Minute), ended.Add(time.Second))
	if n := c.reconcilePressure(); n != 1 {
		t.Fatalf("second pressure pass: %d", n)
	}
	if got := c.suspendsOf(OriginMemoryPressure); len(got) != 1 || got[0] != finite.ID {
		t.Fatalf("expected finite suspend next, got %v", got)
	}

	ended2 := time.Now()
	if _, err := c.store.testExec(`UPDATE commands SET state='checkpointed' WHERE origin=$1`, OriginMemoryPressure); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE attempts SET state='quiesced',exited_at=$1 WHERE id=$2`, ended2.UTC().Format(time.RFC3339Nano), finiteLaunch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	c.ramSeen("a", 2*gib, now.Add(-time.Minute), ended2.Add(time.Second))
	if n := c.reconcilePressure(); n != 0 {
		t.Fatalf("third pressure pass stopped strong persistent: %d", n)
	}
	if suspends, kills := stopsAsked(t, c.store, strong.Attempt.ID); suspends != 0 || kills != 0 {
		t.Fatalf("strong persistent touched under memory pressure: %d %d", suspends, kills)
	}
}

func TestOwnerUseProtectsStrongPersistentFromObservedActivityUntilManualOwnerUse(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.submit(persistentStrong(planSpec("strong-serve", "infer", 1)))
	strong := c.start("exec-a")
	c.submit(persistent(planSpec("weak-serve", "bg", 0)))
	weak := c.start("exec-a")
	finite := c.submit(planSpec("train", "p1", 0))
	c.start("exec-a")

	c.ownerSeen("a", "gpu-GPU-a-0", true)
	c.ownerSeen("a", "a-cpu", true)
	if n := c.reconcileOwners(); n != 1 {
		t.Fatalf("observed owner use first pass: %d", n)
	}
	if _, kills := stopsAsked(t, c.store, weak.Attempt.ID); kills != 1 {
		t.Fatalf("weak persistent kills %d, want 1", kills)
	}
	if suspends, kills := stopsAsked(t, c.store, strong.Attempt.ID); suspends != 0 || kills != 0 {
		t.Fatalf("observed owner use stopped strong persistent: %d %d", suspends, kills)
	}
	if err := c.store.MarkQuarantineTerminated(c.ctx, weak.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE attempts SET state='exited' WHERE id=$1`, weak.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if n := c.reconcileOwners(); n != 1 {
		t.Fatalf("observed owner use second pass: %d", n)
	}
	if got := c.suspendsFor(); len(got) != 1 || got[0] != finite.ID {
		t.Fatalf("expected finite suspended, got %v", got)
	}
	if suspends, kills := stopsAsked(t, c.store, strong.Attempt.ID); suspends != 0 || kills != 0 {
		t.Fatalf("observed owner use still touched strong persistent: %d %d", suspends, kills)
	}

	if _, err := c.store.UseNodeAsOwner(c.ctx, "a", OwnerUseRequest{GPUs: []string{"GPU-a-0"}, Actor: "owner"}); err != nil {
		t.Fatal(err)
	}
	if n := c.reconcileOwners(); n != 1 {
		t.Fatalf("manual owner-use pass: %d", n)
	}
	if _, kills := stopsAsked(t, c.store, strong.Attempt.ID); kills != 1 {
		t.Fatalf("manual owner-use did not kill strong persistent: %d", kills)
	}
}

func TestApplyProjectSwitchesAPersistentTaskBetweenWeakAndStrong(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	persistentExecutions(t, store)
	launch := startNextPersistent(t, store)
	if launch.Execution.PersistentStrong {
		t.Fatal("started as strong before upgrade")
	}

	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentStrongManifest)); err != nil {
		t.Fatalf("upgrade Persistent@v1 -> PersistentStrong@v1: %v", err)
	}
	got, err := store.GetExecution(ctx, launch.Execution.ID)
	if err != nil || !got.PersistentStrong {
		t.Fatalf("live execution after upgrade: %+v %v", got, err)
	}
	submitRoomWaiter(t, store, false)
	if asked, err := store.EnsureRoom(ctx, "executor"); err != nil || len(asked) != 0 {
		t.Fatalf("upgraded live execution killed for room: %v %v", asked, err)
	}

	changedArgv := strings.Replace(persistentStrongManifest, "serve.py", "other.py", 1)
	if _, err := store.ApplyProject(ctx, projectSpec(t, changedArgv)); !errors.Is(err, ErrOrchestrationConflict) {
		t.Fatalf("changing argv on persistent task must still conflict: %v", err)
	}

	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatalf("downgrade PersistentStrong@v1 -> Persistent@v1: %v", err)
	}
	if asked, err := store.EnsureRoom(ctx, "executor"); err != nil || len(asked) != 1 || asked[0] != launch.Attempt.ID {
		t.Fatalf("downgraded execution did not yield: %v %v", asked, err)
	}
}
