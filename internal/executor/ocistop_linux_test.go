package executor

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

type makingRuntime struct {
	fakeRuntime
	entered chan struct{}
}

func (r *makingRuntime) run(ctx context.Context, _ containerSpec, _ func(string, ...any), _ func(string) bool) (string, int, error) {
	close(r.entered)
	select {
	case <-ctx.Done():
		return "", shimNotStarted, ctx.Err()
	case <-time.After(30 * time.Second):
		return "", shimNotStarted, nil
	}
}

func TestAContainerAskedToStopWhileItIsMadeIsStoppedBeforeItStarts(t *testing.T) {
	f := &makingRuntime{entered: make(chan struct{})}
	old := runtimeFor
	runtimeFor = func(kind string) (ociRuntime, bool) { return f, kind == "incus" }
	t.Cleanup(func() { runtimeFor = old })
	dir := t.TempDir()
	runDir := filepath.Join(dir, "run")
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(containerSpec{Instance: "kairo-att-1", AttemptID: "att_1", Image: "x", RunDir: runDir, Argv: []string{"true"}, Runtime: "incus"})
	specPath := filepath.Join(dir, "spec.json")
	if err := os.WriteFile(specPath, body, 0o600); err != nil {
		t.Fatal(err)
	}
	exits := make(chan int, 1)
	go func() { exits <- ociRun(specPath) }()
	<-f.entered
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case exit := <-exits:
		if exit != exitStoppedBeforeStart {
			t.Fatalf("exit %d, want stopped before start", exit)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the instance being made was not given up when asked to stop")
	}
	if _, ok := readNotStarted(dir); ok {
		t.Fatal("marked not started (it would be planned again) though it was asked to stop")
	}
}
