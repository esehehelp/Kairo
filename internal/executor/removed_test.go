package executor

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

type runningRuntime struct {
	fakeRuntime
	mu      sync.Mutex
	running map[string]bool
	killed  []string
}

func (r *runningRuntime) containers(context.Context) ([]ociContainer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []ociContainer
	for id, on := range r.running {
		out = append(out, ociContainer{attempt: id, handle: "kairo-" + id, running: on})
	}
	return out, nil
}

func (r *runningRuntime) kill(_ context.Context, handle string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := strings.TrimPrefix(handle, "kairo-")
	r.running[id] = false
	r.killed = append(r.killed, id)
	return nil
}

func TestAnAttemptOfAnExecutorNoLongerInTheConfigIsStoppedAndToldAbsent(t *testing.T) {
	dir := t.TempDir()
	shimmed, exited := startRecordedShim(t, dir, "att_kindless")
	shimmed.ExecutorID = "gone"
	contained := AttemptRecord{AttemptID: "att_contained", ExecutorID: "gone-too", LeaseID: "lease", Epoch: 2, PID: 0x7ffffff0, Identity: "gone", Kind: "incus"}
	for _, r := range []AttemptRecord{shimmed, contained, {AttemptID: "att_off", ExecutorID: "off", PID: 1}} {
		if err := writeRecord(dir, r); err != nil {
			t.Fatal(err)
		}
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	out, lost, removed := AdoptableAndLost(dir, map[string]bool{"e": true, "off": false}, logger)
	sort.Slice(removed, func(i, j int) bool { return removed[i].AttemptID < removed[j].AttemptID })
	if len(out) != 0 || len(lost) != 0 || len(removed) != 2 || removed[0].AttemptID != "att_contained" || removed[1].AttemptID != "att_kindless" {
		t.Fatalf("adopted %+v, lost %+v, removed %+v", out, lost, removed)
	}
	if !strings.Contains(logs.String(), "an executor disabled in this agent's config") {
		t.Fatalf("a disabled executor's record not warned of:\n%s", logs.String())
	}
	incus := &runningRuntime{running: map[string]bool{"att_contained": true, "att_kindless": true, "att_other": true}}
	old := runtimeFor
	runtimeFor = func(kind string) (ociRuntime, bool) {
		if kind == "incus" {
			return incus, true
		}
		return nil, false
	}
	defer func(poll time.Duration) { runtimeFor, adoptPoll = old, poll }(adoptPoll)
	adoptPoll = 50 * time.Millisecond
	fake := &fakeAbsences{}
	StopRemoved(context.Background(), fake, dir, logger, removed, []string{"incus", "incus"})
	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		t.Fatal("an attempt of an executor no longer in the config still runs")
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(fake.told()) < 2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	told := fake.told()
	var got []string
	for _, a := range told {
		got = append(got, a.ExecutorID+"/"+a.AttemptID)
	}
	sort.Strings(got)
	if len(got) != 2 || got[0] != "gone-too/att_contained" || got[1] != "gone/att_kindless" {
		t.Fatalf("absence told %v", got)
	}
	incus.mu.Lock()
	killed, other := incus.killed, incus.running["att_other"]
	incus.mu.Unlock()
	sort.Strings(killed)
	if len(killed) != 2 || killed[0] != "att_contained" || killed[1] != "att_kindless" || !other {
		t.Fatalf("containers killed %v, another attempt's still running %v", killed, other)
	}
	for _, id := range []string{"att_kindless", "att_contained"} {
		if err := recordGone(recordPath(dir, id)); err != nil {
			t.Fatalf("record %s kept once its absence was told: %v", id, err)
		}
	}
	if _, err := os.Stat(recordPath(dir, "att_off")); err != nil {
		t.Fatalf("a disabled executor's record removed: %v", err)
	}
}
