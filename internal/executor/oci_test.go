package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

type fakeRuntime struct {
	list     []ociContainer
	removed  []string
	exit     int
	ran      bool
	runErr   string
	probeErr string
}

func (f *fakeRuntime) run(_ context.Context, spec containerSpec, _ func(string, ...any), starting func(string) bool) (string, int, error) {
	f.ran = true
	if f.runErr != "" {
		return "", shimNotStarted, errors.New(f.runErr)
	}
	if !starting("ctr-" + spec.Instance) {
		return "ctr-" + spec.Instance, exitStoppedBeforeStart, nil
	}
	writeShimExit(filepath.Join(spec.RunDir, "exit"), f.exit)
	code, _ := readExitFile(filepath.Join(spec.RunDir, "exit"))
	return "ctr-" + spec.Instance, code, nil
}
func (f *fakeRuntime) stop(context.Context, string) error { return nil }
func (f *fakeRuntime) kill(context.Context, string) error { return nil }
func (f *fakeRuntime) stats(context.Context, string) (usageSample, error) {
	ram, written := int64(1<<20), int64(4096)
	return usageSample{ram: &ram, written: &written}, nil
}
func (f *fakeRuntime) remove(_ context.Context, h string) error {
	f.removed = append(f.removed, h)
	return nil
}
func (f *fakeRuntime) containers(context.Context) ([]ociContainer, error) { return f.list, nil }
func (f *fakeRuntime) probe(context.Context) error {
	if f.probeErr != "" {
		return errors.New(f.probeErr)
	}
	return nil
}

func TestTheSweepRemovesContainersOfAttemptsNoLongerRunning(t *testing.T) {
	f := &fakeRuntime{list: []ociContainer{
		{attempt: "att_a", handle: "stopped"},
		{attempt: "att_b", running: true, handle: "running"},
		{attempt: "att_here", handle: "here"},
	}}
	var logs bytes.Buffer
	e := NewLocal("ctr", nil, t.TempDir(), slog.New(slog.NewTextHandler(&logs, nil)))
	e.running = map[string]int{"att_here": 1}
	e.storeWork().sweepContainers(context.Background(), f)
	if !slices.Equal(f.removed, []string{"stopped", "running"}) {
		t.Fatalf("removed %v\n%s", f.removed, logs.String())
	}
}

func TestParseSize(t *testing.T) {
	for in, want := range map[string]int64{"859MiB": 859 << 20, "6.79MB": 6790000, "0B": 0, "1.5GiB": 3 << 29, "826kB": 826000} {
		if got, err := parseSize(in); err != nil || got != want {
			t.Fatalf("%s: %d %v, want %d", in, got, err, want)
		}
	}
	if _, err := parseSize("12"); err == nil {
		t.Fatal("a size without a unit")
	}
}

func TestTheRunnerRunsAndRemovesTheContainer(t *testing.T) {
	f := &fakeRuntime{exit: 7}
	old := runtimeFor
	runtimeFor = func(kind string) (ociRuntime, bool) { return f, kind == "incus" }
	t.Cleanup(func() { runtimeFor = old })
	dir := t.TempDir()
	spec := containerSpec{Instance: "kairo-att-1", AttemptID: "att_1", Image: "x", RunDir: dir, Argv: []string{"true"}, Runtime: "incus"}
	body, _ := json.Marshal(spec)
	specPath := filepath.Join(dir, "spec.json")
	if err := os.WriteFile(specPath, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if exit := ociRun(specPath); exit != 7 || !f.ran || !slices.Equal(f.removed, []string{"ctr-kairo-att-1"}) {
		t.Fatalf("exit %d, ran %v, removed %v", exit, f.ran, f.removed)
	}
	if _, err := os.Stat(specPath); !os.IsNotExist(err) {
		t.Fatalf("the spec stayed: %v", err)
	}
	spec.Runtime = "wslc"
	body, _ = json.Marshal(spec)
	os.WriteFile(specPath, body, 0o600)
	if exit := ociRun(specPath); exit != shimNotStarted {
		t.Fatalf("an unknown runtime: exit %d", exit)
	}
	if specRuntime(containerSpec{}) != "incus" {
		t.Fatal("old specs' runtimes")
	}
}
