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
	c.submit(planSpec("synth", "p1", 0))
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
