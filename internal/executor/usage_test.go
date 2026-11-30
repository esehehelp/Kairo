package executor

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"kairo/internal/store"
)

// value prints a sample's figure.
func value(p *int64) string {
	if p == nil {
		return "unknown"
	}
	return fmt.Sprint(*p)
}

// usageRecorder records the usage reports of a fake coordinator.
type usageRecorder struct {
	Coordinator
	mu      sync.Mutex
	reports []string
}

func (u *usageRecorder) RecordAttemptUsage(_ context.Context, attemptID string, usage store.AttemptUsage) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.reports = append(u.reports, attemptID+" "+value(usage.RAMBytes)+" "+value(usage.DiskWrittenBytes))
	return nil
}

func (u *usageRecorder) last() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.reports...)
}

func TestUsageRoundsReportAHighWaterOfBytesWrittenAndNeverBlock(t *testing.T) {
	recorder := &usageRecorder{}
	e := &Local{ID: "exec", Store: recorder, Logger: slog.New(slog.DiscardHandler)}
	e.trackUsage("att_1", 100, "proc:100:starttime:600")
	n := func(v int64) *int64 { return &v }
	rounds := []usageSample{{ram: n(10), written: n(500)}, {ram: n(8), written: n(300)}, {}}
	release := make(chan struct{})
	round := 0
	e.usageSampler = func(_ context.Context, targets []usageTarget) map[string]usageSample {
		if round == len(rounds) {
			<-release // a round that hangs
		}
		s := rounds[min(round, len(rounds)-1)]
		round++
		return map[string]usageSample{targets[0].attemptID: s}
	}
	for i := range rounds {
		e.usageSampled = time.Time{} // (due)
		e.sampleUsage(context.Background())
		waitFor(t, "the round to end", func() bool {
			e.mu.Lock()
			defer e.mu.Unlock()
			return !e.usageRunning
		})
		if got := len(recorder.last()); got != i+1 {
			t.Fatalf("round %d: %d reports", i, got)
		}
	}
	// written does not go down; an unknown sample is reported as unknown
	if got, want := strings.Join(recorder.last(), ","), "att_1 10 500,att_1 8 500,att_1 unknown unknown"; got != want {
		t.Fatalf("reports %s, want %s", got, want)
	}
	// a hung round holds no tick: further calls return at once and start nothing
	e.usageSampled = time.Time{}
	e.sampleUsage(context.Background())
	done := make(chan struct{})
	go func() {
		e.sampleUsage(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("sampleUsage blocked behind a hung round")
	}
	// an attempt that exits during a round is not reported
	e.untrackUsage("att_1")
	close(release)
	waitFor(t, "the hung round to end", func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return !e.usageRunning
	})
	if got := len(recorder.last()); got != len(rounds) {
		t.Fatalf("%d reports, want %d", got, len(rounds))
	}
}

// The CPU an attempt reports is the most of its means between samples over
// the last cpuWindow, only once they cover a whole window: from the CPU
// time its container took (Incus) or the share its runtime says it takes
// (wslc). A missing sample adds nothing; a CPU time that went back starts
// the window again.
func TestCPUIsTheMostTakenOverAWholeWindow(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	t0 := time.Unix(1_000_000, 0)
	at := func(i int) time.Time { return t0.Add(time.Duration(i) * usageInterval) }
	whole := int(cpuWindow / usageInterval)
	u := &usageState{}
	var taken int64
	for i := 0; i <= whole+7; i++ {
		got := u.cpu(usageSample{cpuNanos: n(taken)}, at(i))
		switch {
		case i < whole && got != nil:
			t.Fatalf("sample %d: %d reported before a whole window", i, *got)
		case i >= whole && i <= whole+6 && (got == nil || *got != 2000):
			t.Fatalf("sample %d: %s, want 2000 (the interval after sample 5)", i, value(got))
		case i == whole+7 && (got == nil || *got != 100):
			t.Fatalf("sample %d: %s, want 100 once 2000 is out of the window", i, value(got))
		}
		rate := int64(100)
		if i == 5 {
			rate = 2000
		}
		taken += rate * int64(usageInterval) / 1000
	}
	if got := u.cpu(usageSample{}, at(whole+8)); got == nil || *got != 100 {
		t.Fatalf("a sample without CPU: %s, want 100", value(got))
	}
	if got := u.cpu(usageSample{cpuNanos: n(0)}, at(whole+9)); got != nil {
		t.Fatalf("a CPU time that went back: %d reported", *got)
	}
	if got := u.cpu(usageSample{cpuNanos: n(int64(usageInterval) / 10)}, at(whole+10)); got != nil {
		t.Fatalf("after a CPU time that went back: %d reported before a whole window", *got)
	}

	w := &usageState{}
	for i := 0; i <= whole; i++ {
		got := w.cpu(usageSample{cpuMillis: n(int64(300 + i))}, at(i))
		if i < whole && got != nil || i == whole && (got == nil || *got != int64(300+whole)) {
			t.Fatalf("wslc sample %d: %s", i, value(got))
		}
	}
}

// What the runtimes say an attempt's container uses.
func TestRuntimesSayWhatAContainerUses(t *testing.T) {
	s, err := wslcUsage([]byte(`{"BlockIO":"578MB / 14.2GB","CPUPerc":"123.45%","MemPerc":"0.88%","MemUsage":"272.7MiB / 30.17GiB","Name":"x"}` + "\n"))
	if err != nil || value(s.ram) != "285946675" || value(s.written) != "14200000000" || value(s.cpuMillis) != "1234" || s.cpuNanos != nil {
		t.Fatalf("wslc: %s %s %s %v", value(s.ram), value(s.written), value(s.cpuMillis), err)
	}
	if s, _ := wslcUsage([]byte(`{"MemUsage":"1MiB / 2GiB","CPUPerc":"--"}`)); s.cpuMillis != nil {
		t.Fatalf("wslc: CPU %d from --", *s.cpuMillis)
	}
	s, err = incusUsage([]byte(`{"cpu":{"allocated_time":8000000000,"usage":809392505000},"memory":{"usage":4096}}`))
	if err != nil || value(s.ram) != "4096" || value(s.cpuNanos) != "809392505000" || s.cpuMillis != nil {
		t.Fatalf("incus: %s %s %v", value(s.ram), value(s.cpuNanos), err)
	}
	if s, _ := incusUsage([]byte(`{"cpu":{"usage":0},"memory":{"usage":4096}}`)); s.cpuNanos != nil {
		t.Fatal("incus: a CPU time of 0 taken as known")
	}
	for millis, want := range map[int64]int64{5: 1, 1000: 100, 6000: 600, 500000: 10000} {
		if got := cpuWeight(millis); got != want {
			t.Fatalf("cpuWeight(%d) = %d, want %d", millis, got, want)
		}
	}
}
