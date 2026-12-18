package provider

import (
	"os"
	"path/filepath"
	"testing"

	"kairo/internal/processidentity"
)

func TestCPUTimesReadsTheNodeAndKairosContainers(t *testing.T) {
	dir := t.TempDir()
	stat := filepath.Join(dir, "stat")
	if err := os.WriteFile(stat, []byte("cpu  1000 0 500 8000 500 0 0 0 0 0\ncpu0 1 2 3 4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cg := filepath.Join(dir, "cgroup")
	for name, usec := range map[string]string{"lxc.payload.kairo-att_a": "2500000", "lxc.payload.kairo-att_b": "500000", "lxc.payload.other": "9000000"} {
		if err := os.MkdirAll(filepath.Join(cg, name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cg, name, "cpu.stat"), []byte("usage_usec "+usec+"\nuser_usec 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := readCPUTimesFrom(stat, cg)
	if err != nil || got.kairoKnown {
		t.Fatalf("without cgroup v2: %+v %v", got, err)
	}
	if err := os.WriteFile(filepath.Join(cg, "cgroup.controllers"), []byte("cpu memory\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err = readCPUTimesFrom(stat, cg)
	if err != nil || !got.kairoKnown || got.total != 100 || got.idle != 85 || got.kairo != 3 {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestCPUTimesCountTheContainersOfTheAgentsIncusProject(t *testing.T) {
	t.Cleanup(func() { processidentity.SetContainerNames("", "kairo-") })
	dir := t.TempDir()
	stat := filepath.Join(dir, "stat")
	if err := os.WriteFile(stat, []byte("cpu  1000 0 500 8000 500 0 0 0 0 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cg := filepath.Join(dir, "cgroup")
	for name, usec := range map[string]string{"lxc.payload.kairo_kairo-att-a": "2000000", "lxc.payload.kairo-att-b": "9000000", "lxc.payload.other_kairo-att-c": "9000000"} {
		if err := os.MkdirAll(filepath.Join(cg, name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cg, name, "cpu.stat"), []byte("usage_usec "+usec+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(cg, "cgroup.controllers"), []byte("cpu\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	processidentity.SetContainerNames("kairo", "kairo-")
	got, err := readCPUTimesFrom(stat, cg)
	if err != nil || !got.kairoKnown || got.kairo != 2 {
		t.Fatalf("the containers of project kairo: %+v %v", got, err)
	}
}
