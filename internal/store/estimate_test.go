package store

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestEstimateKeysMaskWhatChangesBetweenRunsOfOneKind(t *testing.T) {
	train := func(config string) []string {
		return estimateKeys("p", "q", "train-7", []string{"uv", "run", "--no-sync", "python", "-m", "neo_ime.cli", "train", "--config", config})
	}
	a, b := train("configs/shunran-v0.9-30m.toml"), train(`configs\shunran-v0.10-4m.toml`)
	if a[0] != b[0] {
		t.Fatalf("configs differing in numbers only have keys %q and %q", a[0], b[0])
	}
	if c := train("configs/sumire-v8.toml"); c[0] == a[0] || c[1] != a[1] {
		t.Fatalf("another config: keys %q, want the same subcommand key %q and another config key", c[:2], a[1])
	}
	bench := estimateKeys("p", "q", "train-7", []string{"uv", "run", "python", "-m", "neo_ime.cli", "bench", "--config", "configs/shunran-v0.9-30m.toml"})
	if bench[1] == a[1] || bench[2] != a[2] {
		t.Fatalf("another subcommand: keys %q, want another subcommand key and the same Task key", bench[:3])
	}
	if got := commandBase(`D:\tools\bench-f8ce6a2.exe`); got != "bench" {
		t.Fatalf("commandBase = %q", got)
	}
	if got := maskNumbers("eval-f8ce6a2-s14000"); got != "eval-#-s#" {
		t.Fatalf("maskNumbers = %q", got)
	}
	pwsh := estimateKeys("p", "q", "", []string{"pwsh.exe", "-NoProfile", "-Command", "uv run python scripts/collect.py --dry-run"})
	if !strings.Contains(pwsh[0], "\x00collect\x00") {
		t.Fatalf("a -Command line has key %q", pwsh[0])
	}
	served := func(script string) []string {
		return estimateKeys("p", "quantize", "", []string{"python3", "-I", "-X", "utf8", "runtime/serve.py", "--", "python3", "-I", "-X", "utf8", script, "--model", "/kairo/inputs/model"})
	}
	calib, stats := served("quantize/calib.py"), served("quantize/stats.py")
	if calib[1] == stats[1] || !strings.Contains(stats[1], "\x00serve\x00stats") {
		t.Fatalf("interpreter flags taken for the program: keys %q and %q", calib[1], stats[1])
	}
}

func TestRemainingExpectsAnOverrunToTakeAsLongAgain(t *testing.T) {
	for _, c := range []struct{ total, done, want time.Duration }{
		{2 * time.Hour, 30 * time.Minute, 90 * time.Minute},
		{10 * time.Minute, time.Hour, time.Hour},
		{10 * time.Minute, 10 * time.Minute, 10 * time.Minute},
		{10 * time.Second, 20 * time.Second, overrunFloor},
	} {
		if got := remaining(c.total, c.done); got != c.want {
			t.Errorf("remaining(%v, %v) = %v, want %v", c.total, c.done, got, c.want)
		}
	}
	if got := median([]float64{5, 1, 3, 2}); got != 2.5 {
		t.Fatalf("median = %v", got)
	}
}

func (c *planCluster) ran(spec ExecutionSpec, d time.Duration) {
	c.t.Helper()
	c.submit(spec)
	launch := c.start("exec-a")
	epoch := launch.Lease.CoordinationEpoch
	if err := c.store.RecordTerminal(c.ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 0, ""); err != nil {
		c.t.Fatal(err)
	}
	if err := c.store.FinalizeQuiescence(c.ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		c.t.Fatal(err)
	}
	end := time.Now().UTC()
	c.setAttemptTimes(launch.Attempt.ID, end.Add(-d), end)
}

func (c *planCluster) ranHolding(spec ExecutionSpec, ram int64) {
	c.t.Helper()
	spec.ClientRequestID += "-before"
	spec.Scope.Task += "-before"
	c.ranTook(spec, time.Minute, ram)
}

func ranBefore(spec ExecutionSpec) ExecutionSpec {
	spec.ClientRequestID += "-before"
	spec.Scope.Task += "-before"
	return spec
}

func (c *planCluster) ranTook(spec ExecutionSpec, d time.Duration, ram int64) {
	c.t.Helper()
	c.ranOn("exec-a", spec, d, ram)
}

func (c *planCluster) ranOn(executorID string, spec ExecutionSpec, d time.Duration, ram int64) {
	c.t.Helper()
	c.submit(spec)
	launch := c.start(executorID)
	if err := c.store.RecordAttemptUsage(c.ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &ram}); err != nil {
		c.t.Fatal(err)
	}
	epoch := launch.Lease.CoordinationEpoch
	if err := c.store.RecordTerminal(c.ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 0, ""); err != nil {
		c.t.Fatal(err)
	}
	for _, r := range launch.Resources {
		if r.Kind == "gpu" {
			c.observe(r.ID, 24*gib, 23*gib)
		}
	}
	if err := c.store.FinalizeQuiescence(c.ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		c.t.Fatal(err)
	}
	end := time.Now().UTC()
	c.setAttemptTimes(launch.Attempt.ID, end.Add(-d), end)
}

func (c *planCluster) started(launch *Launch, ago time.Duration) {
	c.t.Helper()
	c.setAttemptTimes(launch.Attempt.ID, time.Now().UTC().Add(-ago), time.Time{})
}

func (c *planCluster) setAttemptTimes(attemptID string, started, exited time.Time) {
	c.t.Helper()
	var exitedAt any
	if !exited.IsZero() {
		exitedAt = exited.Format(time.RFC3339Nano)
	}
	if _, err := c.store.exec(c.ctx, `UPDATE attempts SET started_at=$1,exited_at=COALESCE($2,exited_at) WHERE id=$3`, started.Format(time.RFC3339Nano), exitedAt, attemptID); err != nil {
		c.t.Fatal(err)
	}
	c.store.runs.invalidate()
}

func TestPlannerBackfillsWorkThatEndsBeforeAHeldExecutionStarts(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	c.ran(planSpec("train-1", "p1", 0), 2*time.Hour)
	c.ran(planSpec("eval-1", "p3", 0), 10*time.Minute)
	c.ran(planSpec("long-1", "p3", 0), 5*time.Hour)

	c.submit(planSpec("train-2", "p1", 1))
	c.started(c.start("exec-a"), 30*time.Minute)
	big := c.submit(planSpec("big", "p2", 2))
	long := c.submit(planSpec("long-2", "p3", 1))
	fresh := c.submit(planSpec("fresh", "p4", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into big's hold", r.Execution.ClientRequestID)
	}
	if w := c.wait(big.ID); w.Reason != "gpu_leased" || !strings.Contains(w.Message, "expected to start in about 1h30m") {
		t.Fatalf("big waits for %+v", w)
	}
	for _, e := range []ExecutionRequest{long, fresh} {
		if w := c.wait(e.ID); w.Reason != "held_for_earlier" {
			t.Fatalf("%s waits for %+v", e.ClientRequestID, w)
		}
	}
	eval := c.submit(planSpec("eval-2", "p3", 1))
	c.expectReserved("exec-a", eval)
}

func TestAShortRunIsExpectedToStartWhenWorkEndsBeforeALaterHoldBegins(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 3, 16000, 64, 500)
	c.ran(planSpec("train-1", "p1", 0), 10*time.Minute)
	c.ran(planSpec("long-1", "p3", 0), 7*time.Hour)
	c.ran(planSpec("big-1", "p2", 0), 5*time.Minute)
	c.ran(planSpec("calib-1", "p4", 0), 7*time.Minute)

	c.submit(planSpec("train-2", "p1", 1))
	c.started(c.start("exec-a"), 2*time.Minute)
	c.submit(planSpec("long-2", "p3", 1))
	c.started(c.start("exec-a"), 0)
	big := c.submit(planSpec("big-2", "p2", 3))
	calib := c.submit(planSpec("calib-2", "p4", 2))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(big.ID); !strings.Contains(w.Message, "expected to start in about 7h") {
		t.Fatalf("big waits for %+v", w)
	}
	if w := c.wait(calib.ID); !strings.Contains(w.Message, "expected to start in about 8 min") {
		t.Fatalf("calib, which ends hours before big's hold begins, waits for %+v", w)
	}
}

func TestPlannerExpectsAnOverrunningRunToTakeAsLongAgain(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	c.ran(planSpec("train-1", "p1", 0), 10*time.Minute)
	c.ran(planSpec("eval-1", "p3", 0), 30*time.Minute)
	c.ran(planSpec("long-1", "p3", 0), 2*time.Hour)

	c.submit(planSpec("train-2", "p1", 1))
	c.started(c.start("exec-a"), time.Hour)
	big := c.submit(planSpec("big", "p2", 2))
	long := c.submit(planSpec("long-2", "p3", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into big's hold", r.Execution.ClientRequestID)
	}
	if w := c.wait(big.ID); !strings.Contains(w.Message, "expected to start in about 1h00m") {
		t.Fatalf("big waits for %+v", w)
	}
	if w := c.wait(long.ID); w.Reason != "held_for_earlier" {
		t.Fatalf("long waits for %+v", w)
	}
	eval := c.submit(planSpec("eval-2", "p3", 1))
	c.expectReserved("exec-a", eval)
}

func (c *planCluster) progressed(attemptID string, at time.Time, current, total float64) {
	c.t.Helper()
	if _, err := c.store.exec(c.ctx, `INSERT INTO attempt_progress(attempt_id,observed_at,unit,current,total,progress_json) VALUES($1,$2::timestamptz,'step',$3,$4,'{}')`,
		attemptID, at.Format(time.RFC3339Nano), current, total); err != nil {
		c.t.Fatal(err)
	}
}

func TestPlannerExpectsARunReportingProgressToEndAtItsPace(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	c.ran(planSpec("train-1", "p1", 0), 10*time.Minute)

	c.submit(planSpec("train-2", "p1", 1))
	launch := c.start("exec-a")
	c.started(launch, time.Hour)
	now := time.Now().UTC()
	c.progressed(launch.Attempt.ID, now.Add(-90*time.Minute), 0, 1900)
	c.progressed(launch.Attempt.ID, now.Add(-40*time.Minute), 300, 1900)
	c.progressed(launch.Attempt.ID, now.Add(-20*time.Minute), 500, 1900)
	c.progressed(launch.Attempt.ID, now, 700, 1900)
	big := c.submit(planSpec("big", "p2", 2))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(big.ID); !strings.Contains(w.Message, "expected to start in about 2h00m") {
		t.Fatalf("big waits for %+v", w)
	}
}

func TestPlannerFallsBackToHistoryWhenProgressIsOldOrFlat(t *testing.T) {
	for name, samples := range map[string][][2]float64{
		"old":  {{-90, 100}, {-60, 400}},
		"flat": {{-40, 700}, {0, 700}},
	} {
		t.Run(name, func(t *testing.T) {
			c := newPlanCluster(t)
			c.node("a", 2, 16000, 64, 500)
			c.ran(planSpec("train-1", "p1", 0), 10*time.Minute)

			c.submit(planSpec("train-2", "p1", 1))
			launch := c.start("exec-a")
			c.started(launch, time.Hour)
			now := time.Now().UTC()
			for _, s := range samples {
				c.progressed(launch.Attempt.ID, now.Add(time.Duration(s[0])*time.Minute), s[1], 1900)
			}
			big := c.submit(planSpec("big", "p2", 2))
			if r := c.reserve("exec-a"); r != nil {
				t.Fatalf("reserved %s", r.Execution.ClientRequestID)
			}
			if w := c.wait(big.ID); !strings.Contains(w.Message, "expected to start in about 1h00m") {
				t.Fatalf("big waits for %+v", w)
			}
		})
	}
}

func TestPlannerCountsRunningWorkUpToThePeakRunsLikeItReached(t *testing.T) {
	run := func(t *testing.T, history, sampled bool, gpus int) (*planCluster, ExecutionRequest) {
		c := newPlanCluster(t)
		c.node("a", 1, 16000, 64, 500)
		if history {
			c.ranTook(planSpec("compress-1", "p1", 0), time.Minute, 6*gib)
		}
		c.ranHolding(planSpec("other", "p2", 0), 4*gib)
		c.submit(planSpec("compress-9", "p1", gpus))
		running := c.start("exec-a")
		if sampled {
			used := int64(100 << 20)
			if err := c.store.RecordAttemptUsage(c.ctx, running.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
				t.Fatal(err)
			}
		}
		c.observe("a-ram", 64*gib, 10*gib)
		return c, c.submit(planSpec("other", "p2", 0))
	}
	t.Run("no run like it", func(t *testing.T) {
		c, other := run(t, false, true, 0)
		c.expectReserved("exec-a", other)
	})
	for _, tc := range []struct {
		name             string
		history, sampled bool
		gpus             int
	}{{"a run like it", true, true, 0}, {"its use not known", true, false, 0}, {"holding a GPU", true, true, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			c, other := run(t, tc.history, tc.sampled, tc.gpus)
			if r := c.reserve("exec-a"); r != nil {
				t.Fatalf("reserved %s beside a run whose like reached 6 GiB", r.Execution.ClientRequestID)
			}
			w := c.wait(other.ID)
			if w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "5.5 GiB ram needed") {
				t.Fatalf("other waits for %+v", w)
			}
			if held := strings.Contains(w.Message, "held for p1/compress-9 to grow to 6.0 GiB, the most runs like it used ("); held != tc.sampled {
				t.Fatalf("other's wait names the room held for compress-9 to grow (%v, its use sampled %v): %s", held, tc.sampled, w.Message)
			}
		})
	}
}

func TestTheRAMPeakComesFromASpecificKeyNotTheQueues(t *testing.T) {
	keys := estimateKeys("p", "q", "compress-4", []string{"run", "compress-4"})
	h := &runHistory{ram: map[string][]int64{keys[3]: {1 << 20}}}
	if got, ok := h.ramPeak(keys); ok {
		t.Fatalf("from a queue's runs: %d", got)
	}
	h.ram[keys[2]] = []int64{1 << 30, 2 << 30, 1 << 29}
	if got, ok := h.ramPeak(keys); !ok || got != 2<<30 {
		t.Fatalf("peak %d %v, want %d", got, ok, 2<<30)
	}
	if got := ramToAdmit(2 << 30); got != 2<<30+512<<20+ramHeadroom {
		t.Fatalf("admitted at %d", got)
	}
}

func TestTaskDetailShowsTheRAMAnAttemptWasSeenToUse(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, orchestrationManifest())); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	launch := launchNext(t, store)
	detail, err := store.GetTaskDetail(ctx, "orchestrated", "prepare")
	if err != nil {
		t.Fatal(err)
	}
	if got := detail.Executions[0].Attempts[0].RAMPeakBytes; got != nil {
		t.Fatalf("ram peak before any sample: %d", *got)
	}
	used := int64(300 << 20)
	if err := store.RecordAttemptUsage(ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	if detail, err = store.GetTaskDetail(ctx, "orchestrated", "prepare"); err != nil {
		t.Fatal(err)
	}
	if got := detail.Executions[0].Attempts[0].RAMPeakBytes; got == nil || *got != used {
		t.Fatalf("ram peak %v", got)
	}
	if got := detail.Executions[0].Attempts[0].RAMHeldPeak; got != nil {
		t.Fatalf("held ram peak before the init said any: %d", *got)
	}
	for _, held := range [][2]int64{{100 << 20, 200 << 20}, {50 << 20, 150 << 20}} {
		current, peak := held[0], held[1]
		if err := store.RecordAttemptUsage(ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &used, RAMHeldBytes: &current, RAMHeldPeakBytes: &peak}); err != nil {
			t.Fatal(err)
		}
	}
	if detail, err = store.GetTaskDetail(ctx, "orchestrated", "prepare"); err != nil {
		t.Fatal(err)
	}
	if got := detail.Executions[0].Attempts[0].RAMHeldPeak; got == nil || *got != 200<<20 {
		t.Fatalf("held ram peak %v, want the highest the init said", got)
	}
}

func TestAServeWaitingBehindAnotherServeIsNotExpectedToStartWhenThatCouldBeStopped(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	c.ranHolding(persistent(planSpec("serve-one", "inf", 1)), 4*gib)
	c.ranHolding(persistent(planSpec("serve-two", "inf", 1)), 4*gib)
	c.ran(planSpec("train-1", "p2", 0), 5*time.Hour)
	c.submit(persistent(planSpec("serve-one", "inf", 1)))
	c.started(c.start("exec-a"), 30*time.Minute)
	c.submit(planSpec("train-2", "p2", 1))
	c.started(c.start("exec-a"), time.Hour)
	two := c.submit(persistent(planSpec("serve-two", "inf", 1)))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on a node whose GPUs are both held", r.Execution.ClientRequestID)
	}
	if w := c.wait(two.ID); w.Reason != "gpu_leased" || !strings.Contains(w.Message, "expected to start in about 4h00m") {
		t.Fatalf("a serve behind a serve, which nothing stops for it, and work ending in 4h waits for %+v", w)
	}
}
