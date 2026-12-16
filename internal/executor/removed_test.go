package executor

import (
	"context"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"kairo/internal/processidentity"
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

func (r *runningRuntime) state() ([]string, map[string]bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	killed := append([]string(nil), r.killed...)
	sort.Strings(killed)
	running := map[string]bool{}
	for id, on := range r.running {
		running[id] = on
	}
	return killed, running
}

func fakeRuntimes(t *testing.T, runtimes map[string]ociRuntime, present map[string]bool) {
	t.Helper()
	old, oldPresent, poll := runtimeFor, runtimePresent, adoptPoll
	runtimeFor = func(kind string) (ociRuntime, bool) {
		rt, ok := runtimes[kind]
		return rt, ok
	}
	runtimePresent = func(kind string) bool { return present[kind] }
	adoptPoll = 50 * time.Millisecond
	t.Cleanup(func() { runtimeFor, runtimePresent, adoptPoll = old, oldPresent, poll })
}

func toldOf(fake *fakeAbsences, want int) []string {
	deadline := time.Now().Add(10 * time.Second)
	for len(fake.told()) < want && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(20 * adoptPoll)
	var got []string
	for _, a := range fake.told() {
		got = append(got, a.ExecutorID+"/"+a.AttemptID)
	}
	sort.Strings(got)
	return got
}

func TestAnAttemptOfAnExecutorNoLongerInTheConfigIsStoppedAndToldAbsent(t *testing.T) {
	dir := t.TempDir()
	shimmed, exited := startRecordedShim(t, dir, "att_kindless")
	shimmed.ExecutorID = "gone"
	contained := AttemptRecord{AttemptID: "att_typed", ExecutorID: "gone-too", LeaseID: "lease", Epoch: 2, PID: 0x7ffffff0, Identity: "gone", Kind: "incus", NodeID: "here"}
	elsewhere := AttemptRecord{AttemptID: "att_elsewhere", ExecutorID: "gone", PID: 0x7ffffff0, Identity: "gone", Kind: "incus", NodeID: "there"}
	foreign := AttemptRecord{AttemptID: "att_foreign", ExecutorID: "not-here", PID: 0x7ffffff0, Identity: "gone", Kind: "incus"}
	unconfirmed := AttemptRecord{AttemptID: "att_unconfirmed", ExecutorID: "gone", PID: 0x7ffffff0, Identity: "gone", Kind: "incus"}
	unknownKind := AttemptRecord{AttemptID: "att_unknown_kind", ExecutorID: "gone", PID: 0x7ffffff0, Identity: "gone", Kind: "podman", NodeID: "here"}
	self, err := processidentity.ForPID(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	disabled := AttemptRecord{AttemptID: "att_off", ExecutorID: "off", PID: 0x7ffffff0, Identity: "gone", Kind: "incus", NodeID: "here"}
	running := AttemptRecord{AttemptID: "att_running", ExecutorID: "e", PID: os.Getpid(), Identity: self, NodeID: "here"}
	for _, r := range []AttemptRecord{shimmed, contained, elsewhere, foreign, unconfirmed, unknownKind, disabled, running} {
		if err := writeRecord(dir, r); err != nil {
			t.Fatal(err)
		}
	}
	var logs syncBuffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	out, lost, removed := AdoptableAndLost(dir, map[string]bool{"e": true, "off": false}, logger)
	if len(out) != 1 || out[0].AttemptID != "att_running" || len(lost) != 0 || len(removed) != 7 || !slices.ContainsFunc(removed, func(r AttemptRecord) bool { return r.AttemptID == "att_off" }) {
		t.Fatalf("adopted %+v, lost %+v, removed %+v: an enabled executor's attempt is adopted, a disabled one's stopped", out, lost, removed)
	}
	incus := &runningRuntime{running: map[string]bool{"att_typed": true, "att_elsewhere": true, "att_foreign": true, "att_unconfirmed": true, "att_off": true, "att_other": true}}
	wslc := &runningRuntime{running: map[string]bool{"att_kindless": true, "att_typed": true}}
	fakeRuntimes(t, map[string]ociRuntime{"incus": incus, "wslc": wslc}, map[string]bool{"incus": true, "wslc": true})
	fake := &fakeAbsences{}
	StopRemoved(context.Background(), fake, dir, logger, removed, "here", []string{"gone", "gone-too", "off"}, []string{"att_kindless", "att_foreign"})
	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		t.Fatal("an attempt of an executor no longer in the config still runs")
	}
	if got := toldOf(fake, 3); len(got) != 3 || got[0] != "gone-too/att_typed" || got[1] != "gone/att_kindless" || got[2] != "off/att_off" {
		t.Fatalf("absence told %v", got)
	}
	if killed, running := incus.state(); len(killed) != 2 || killed[0] != "att_off" || killed[1] != "att_typed" || !running["att_elsewhere"] || !running["att_foreign"] || !running["att_unconfirmed"] || !running["att_other"] {
		t.Fatalf("incus containers killed %v, left %v", killed, running)
	}
	if killed, running := wslc.state(); len(killed) != 1 || killed[0] != "att_kindless" || !running["att_typed"] {
		t.Fatalf("wslc containers killed %v, left %v: an incus attempt's namesake in wslc is not its container", killed, running)
	}
	for _, id := range []string{"att_kindless", "att_typed", "att_off"} {
		if err := recordGone(recordPath(dir, id)); err != nil {
			t.Fatalf("record %s kept once its absence was told: %v", id, err)
		}
	}
	for _, id := range []string{"att_elsewhere", "att_foreign", "att_unconfirmed", "att_unknown_kind", "att_running"} {
		if _, err := os.Stat(recordPath(dir, id)); err != nil {
			t.Fatalf("record %s, not this node's to stop, removed: %v", id, err)
		}
	}
	for _, want := range []string{"launched on another node: left alone", "which the daemon does not have on this node: left alone",
		"naming no node, which the daemon does not have as a lost attempt of this node: left alone", "whose runtime cannot be looked into here: left alone until it can"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("not warned %q:\n%s", want, logs.String())
		}
	}
}

func TestARuntimeNotOnTheHostHoldsNoKindlessAttemptButKeepsATypedOne(t *testing.T) {
	dir := t.TempDir()
	r := AttemptRecord{AttemptID: "att_dead", ExecutorID: "gone", PID: 0x7ffffff0, Identity: "gone"}
	typed := AttemptRecord{AttemptID: "att_typed", ExecutorID: "gone", PID: 0x7ffffff0, Identity: "gone", Kind: "incus", NodeID: "here"}
	for _, x := range []AttemptRecord{r, typed} {
		if err := writeRecord(dir, x); err != nil {
			t.Fatal(err)
		}
	}
	down := &absentRuntime{listFail: true}
	fakeRuntimes(t, map[string]ociRuntime{"incus": down, "wslc": down}, map[string]bool{})
	fake := &fakeAbsences{}
	StopRemoved(context.Background(), fake, dir, slog.Default(), []AttemptRecord{r, typed}, "here", []string{"gone"}, []string{"att_dead", "att_typed"})
	if got := toldOf(fake, 1); len(got) != 1 || got[0] != "gone/att_dead" {
		t.Fatalf("absence told %v: a runtime not on the host was asked for a kindless record, or one whose runtime cannot be looked into was told absent", got)
	}
	if err := recordGone(recordPath(dir, "att_dead")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(recordPath(dir, "att_typed")); err != nil {
		t.Fatalf("a record whose runtime cannot be looked into was removed: %v", err)
	}
}
