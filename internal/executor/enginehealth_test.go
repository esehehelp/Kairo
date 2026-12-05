package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestAContainerThatNeverStartedIsMarkedOutsideWhatTheContainerSees(t *testing.T) {
	f := &fakeRuntime{runErr: "wslc pull: read-only file system"}
	old := runtimeFor
	runtimeFor = func(kind string) (ociRuntime, bool) { return f, kind == "incus" }
	t.Cleanup(func() { runtimeFor = old })
	dir := t.TempDir()
	runDir := filepath.Join(dir, "run")
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		t.Fatal(err)
	}
	spec := containerSpec{Instance: "kairo-att-1", AttemptID: "att_1", Image: "x", RunDir: runDir, Argv: []string{"true"}, Runtime: "incus"}
	body, _ := json.Marshal(spec)
	specPath := filepath.Join(dir, "spec.json")
	if err := os.WriteFile(specPath, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if exit := ociRun(specPath); exit != shimNotStarted {
		t.Fatalf("exit %d", exit)
	}
	why, ok := readNotStarted(dir)
	if !ok || why != "wslc pull: read-only file system" {
		t.Fatalf("marker %q %v", why, ok)
	}
	if _, ok := readNotStarted(runDir); ok {
		t.Fatal("marked where the container writes")
	}
}

type fakeHealth struct {
	Coordinator
	mu       sync.Mutex
	recorded []string
}

func (f *fakeHealth) RecordEngineHealth(_ context.Context, executorID, problem string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recorded = append(f.recorded, executorID+":"+problem)
	return nil
}

func TestAnEngineThatFailsHoldsReservationsAndIsToldOnceUntilItWorks(t *testing.T) {
	f := &fakeRuntime{probeErr: "incus query: connection refused"}
	old := runtimeFor
	runtimeFor = func(kind string) (ociRuntime, bool) { return f, kind == "incus" }
	t.Cleanup(func() { runtimeFor = old })
	st := &fakeHealth{}
	var logs bytes.Buffer
	e := storesExecutor(t, st, &logs)
	e.Kind = "incus"
	ctx := context.Background()
	e.checkEngine(ctx)
	if !e.engineFails() || len(st.recorded) != 1 || st.recorded[0] != "exec:incus query: connection refused" {
		t.Fatalf("failing: %v %v", e.engineFails(), st.recorded)
	}
	e.checkEngine(ctx)
	if len(st.recorded) != 1 {
		t.Fatalf("probed again before its interval: %v", st.recorded)
	}
	f.probeErr = ""
	e.engineCheckSoon()
	e.checkEngine(ctx)
	if e.engineFails() || len(st.recorded) != 2 || st.recorded[1] != "exec:" {
		t.Fatalf("working again: %v %v", e.engineFails(), st.recorded)
	}
	if !strings.Contains(logs.String(), "container engine works again") {
		t.Fatalf("logs:\n%s", logs.String())
	}
	e.engineCheckSoon()
	e.checkEngine(ctx)
	if len(st.recorded) != 2 {
		t.Fatalf("told again with nothing changed: %v", st.recorded)
	}
	e.Kind = ""
	e.engineCheckSoon()
	e.checkEngine(ctx)
	if len(st.recorded) != 2 {
		t.Fatalf("probed an executor that runs no containers: %v", st.recorded)
	}
}

type hungProbe struct {
	fakeRuntime
	probing chan struct{}
	release chan struct{}
}

func (h *hungProbe) probe(ctx context.Context) error {
	close(h.probing)
	select {
	case <-h.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestAHungEngineProbeRunsBesideTheTickAndLeavesReservingFree(t *testing.T) {
	h := &hungProbe{probing: make(chan struct{}), release: make(chan struct{})}
	old := runtimeFor
	runtimeFor = func(kind string) (ociRuntime, bool) { return h, kind == "incus" }
	t.Cleanup(func() { runtimeFor = old })
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	e.Kind = "incus"
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		e.maintainEngine(ctx)
	}()
	<-h.probing
	if !e.engineMu.TryLock() {
		t.Fatal("reserving held while the engine is probed")
	}
	e.engineMu.Unlock()
	if e.engineFails() {
		t.Fatal("an engine still being probed taken as failing")
	}
	close(h.release)
	cancel()
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("engine upkeep did not end with its context")
	}
}

type flakyHealth struct {
	fakeHealth
	fails int
}

func (f *flakyHealth) RecordEngineHealth(ctx context.Context, executorID, problem string) error {
	f.mu.Lock()
	if f.fails > 0 {
		f.fails--
		f.mu.Unlock()
		return errors.New("daemon unreachable")
	}
	f.mu.Unlock()
	return f.fakeHealth.RecordEngineHealth(ctx, executorID, problem)
}

func TestAnEngineHealthNotRecordedIsRecordedAgainSoon(t *testing.T) {
	f := &fakeRuntime{probeErr: "wslc volume: exit status 1"}
	old, again := runtimeFor, engineRecordAgain
	runtimeFor = func(kind string) (ociRuntime, bool) { return f, kind == "incus" }
	engineRecordAgain = 10 * time.Millisecond
	t.Cleanup(func() { runtimeFor, engineRecordAgain = old, again })
	st := &flakyHealth{fails: 1}
	var logs bytes.Buffer
	e := storesExecutor(t, st, &logs)
	e.Kind = "incus"
	ctx := context.Background()
	e.checkEngine(ctx)
	e.reportEngineAgain(ctx)
	if len(st.recorded) != 0 {
		t.Fatalf("recorded again before its pause: %v", st.recorded)
	}
	time.Sleep(20 * time.Millisecond)
	e.reportEngineAgain(ctx)
	if len(st.recorded) != 1 || st.recorded[0] != "exec:wslc volume: exit status 1" {
		t.Fatalf("recorded %v", st.recorded)
	}
	time.Sleep(20 * time.Millisecond)
	e.reportEngineAgain(ctx)
	if len(st.recorded) != 1 {
		t.Fatalf("recorded again with nothing changed: %v", st.recorded)
	}
}

func TestAWedgedSessionIsMadeAgainWithinItsDeadlineAndHoldsReservingMeanwhile(t *testing.T) {
	f := &fakeRuntime{probeErr: "wslc volume: exit status 1"}
	old, deadline := runtimeFor, engineRestartTimeout
	runtimeFor = func(kind string) (ociRuntime, bool) { return f, kind == "wslc" }
	engineRestartTimeout = 200 * time.Millisecond
	t.Cleanup(func() { runtimeFor, engineRestartTimeout = old, deadline })
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	e.Kind = "wslc"
	entered := make(chan struct{}, 8)
	e.engine = &wslcEngine{run: func(ctx context.Context, _ ...string) ([]byte, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	done := make(chan struct{})
	at := time.Now()
	go func() {
		defer close(done)
		e.checkEngine(context.Background())
	}()
	<-entered
	if e.engineMu.TryLock() {
		e.engineMu.Unlock()
		t.Fatal("reserving left free while the session is made again")
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("making the session again did not end at its deadline")
	}
	if took := time.Since(at); took > 5*time.Second || !strings.Contains(logs.String(), "its session not made again") {
		t.Fatalf("took %s; logs:\n%s", took, logs.String())
	}
	if !e.engineMu.TryLock() {
		t.Fatal("reserving still held")
	}
	e.engineMu.Unlock()
}
