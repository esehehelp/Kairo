package store

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
)

func (c *planCluster) ranTaking(spec ExecutionSpec, d time.Duration, cpuPeak int64) {
	c.t.Helper()
	c.submit(spec)
	launch := c.start("exec-a")
	if err := c.store.RecordAttemptUsage(c.ctx, launch.Attempt.ID, AttemptUsage{CPUPeakMillis: &cpuPeak}); err != nil {
		c.t.Fatal(err)
	}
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

func TestRecordAttemptUsageKeepsPeaksAndTheLongestCPUSpan(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 8000, 64, 500)
	c.submit(planSpec("synth", "p1", 0, 4000, 1))
	launch := c.start("exec-a")
	n := func(v int64) *int64 { return &v }
	report := func(u AttemptUsage) {
		t.Helper()
		if err := c.store.RecordAttemptUsage(c.ctx, launch.Attempt.ID, u); err != nil {
			t.Fatal(err)
		}
	}
	read := func() string {
		t.Helper()
		var ram, ramPeak, cpu, cpuPeak, taken, covered sql.NullInt64
		if err := c.store.db.QueryRowContext(c.ctx, `SELECT ram_bytes,ram_peak_bytes,cpu_millis,cpu_peak_millis,cpu_time_ms,cpu_covered_ms FROM attempt_usage WHERE attempt_id=$1`,
			launch.Attempt.ID).Scan(&ram, &ramPeak, &cpu, &cpuPeak, &taken, &covered); err != nil {
			t.Fatal(err)
		}
		f := func(v sql.NullInt64) string {
			if !v.Valid {
				return "-"
			}
			return fmt.Sprint(v.Int64)
		}
		return strings.Join([]string{f(ram), f(ramPeak), f(cpu), f(cpuPeak), f(taken), f(covered)}, " ")
	}
	first := AttemptUsage{RAMBytes: n(500), CPUPeakMillis: n(900), CPUTimeMillis: n(6000), CPUCoveredMillis: n(30000)}
	report(first)
	report(first)
	if got, want := read(), "500 500 - 900 6000 30000"; got != want {
		t.Fatalf("after one report sent twice: %s, want %s", got, want)
	}
	report(AttemptUsage{RAMBytes: n(200), CPUMillis: n(1200), CPUPeakMillis: n(1000), CPUTimeMillis: n(20000), CPUCoveredMillis: n(60000)})
	if got, want := read(), "200 500 1200 1200 20000 60000"; got != want {
		t.Fatalf("after a lower RAM and a higher window: %s, want %s", got, want)
	}
	report(AttemptUsage{RAMBytes: n(800), CPUPeakMillis: n(100), CPUTimeMillis: n(10), CPUCoveredMillis: n(15000)})
	if got, want := read(), "800 800 1200 1200 20000 60000"; got != want {
		t.Fatalf("after an agent that began counting again: %s, want %s", got, want)
	}
	report(AttemptUsage{RAMBytes: n(900), RAMHeldBytes: n(300), RAMHeldPeakBytes: n(400)})
	observed := func() (held sql.NullInt64, at string) {
		t.Helper()
		if err := c.store.db.QueryRowContext(c.ctx, `SELECT ram_held_bytes,observed_at FROM attempt_usage WHERE attempt_id=$1`, launch.Attempt.ID).Scan(&held, &at); err != nil {
			t.Fatal(err)
		}
		return held, at
	}
	_, before := observed()
	report(AttemptUsage{})
	if got, want := read(), "900 900 1200 1200 20000 60000"; got != want {
		t.Fatalf("after a report that knew nothing: %s, want %s", got, want)
	}
	if held, at := observed(); !held.Valid || held.Int64 != 300 || at != before {
		t.Fatalf("after a report that knew nothing: held %v observed at %s, want 300 at %s", held, at, before)
	}
}

func TestExpectedCPUNeedsThreeRunsOfASpecificKey(t *testing.T) {
	keys := estimateKeys("p", "q", "synth-4", []string{"run", "synth-4"})
	h := &runHistory{cpu: map[string][]int64{keys[2]: {400, 800}, keys[3]: {100, 100, 100}}}
	if got, ok := h.expectedCPU(keys); ok {
		t.Fatalf("from two runs, or a queue's: %d", got)
	}
	h.cpu[keys[2]] = append(h.cpu[keys[2]], 600)
	if got, ok := h.expectedCPU(keys); !ok || got != 800+200+cpuHeadroom {
		t.Fatalf("expected %d %v, want %d", got, ok, 800+200+cpuHeadroom)
	}
}

func TestPlannerCountsUnmeasuredCPUAsRunsLikeItTook(t *testing.T) {
	run := func(t *testing.T, history int, measured int64) (*planCluster, ExecutionRequest) {
		c := newPlanCluster(t)
		c.node("a", 0, 8000, 64, 500)
		for i := 1; i <= history; i++ {
			c.ranTaking(planSpec(fmt.Sprintf("synth-%d", i), "p1", 0, 4000, 1), time.Minute, 500)
		}
		c.submit(planSpec("synth-9", "p1", 0, 4000, 1))
		running := c.start("exec-a")
		if measured >= 0 {
			if err := c.store.RecordAttemptUsage(c.ctx, running.Attempt.ID, AttemptUsage{CPUMillis: &measured}); err != nil {
				t.Fatal(err)
			}
		}
		return c, c.submit(planSpec("ci", "p2", 0, 6000, 1))
	}
	t.Run("three runs like it", func(t *testing.T) {
		c, ci := run(t, 3, -1)
		c.expectReserved("exec-a", ci)
	})
	for _, tc := range []struct {
		name     string
		history  int
		measured int64
	}{{"two runs like it", 2, -1}, {"its own use measured", 3, 3000}} {
		t.Run(tc.name, func(t *testing.T) {
			c, ci := run(t, tc.history, tc.measured)
			if r := c.reserve("exec-a"); r != nil {
				t.Fatalf("reserved %s", r.Execution.ClientRequestID)
			}
			if w := c.wait(ci.ID); w.Reason != "insufficient_cpu" {
				t.Fatalf("ci waits for %+v", w)
			}
		})
	}
}

func TestPlannerCountsRAMUpToThePeakRunsLikeItReached(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	for i := 1; i <= 3; i++ {
		c.submit(planSpec(fmt.Sprintf("compress-%d", i), "p1", 0, 1000, 8))
		launch := c.start("exec-a")
		for _, ram := range []int64{6 << 30, 300 << 20} {
			if err := c.store.RecordAttemptUsage(c.ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &ram}); err != nil {
				t.Fatal(err)
			}
		}
		epoch := launch.Lease.CoordinationEpoch
		if err := c.store.RecordTerminal(c.ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 0, ""); err != nil {
			t.Fatal(err)
		}
		if err := c.store.FinalizeQuiescence(c.ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
			t.Fatal(err)
		}
		end := time.Now().UTC()
		c.setAttemptTimes(launch.Attempt.ID, end.Add(-time.Minute), end)
	}
	c.submit(planSpec("compress-9", "p1", 0, 1000, 8))
	running := c.start("exec-a")
	used := int64(100 << 20)
	if err := c.store.RecordAttemptUsage(c.ctx, running.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	c.observe("a-ram", 64*gib, 10*gib)
	other := c.submit(planSpec("other", "p2", 0, 1000, 9))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside a run whose like reached 6 GiB", r.Execution.ClientRequestID)
	}
	if w := c.wait(other.ID); w.Reason != "insufficient_ram" {
		t.Fatalf("other waits for %+v", w)
	}
}
