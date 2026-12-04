package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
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
