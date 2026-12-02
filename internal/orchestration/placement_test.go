package orchestration

import (
	"strings"
	"testing"
)

func placementTask(extra string) string {
	return `schema_version = 1
[project]
name = "train"
[images.base]
ref = "ghcr.io/example/base@sha256:` + strings.Repeat("a", 64) + `"
[[tasks]]
name = "fit"
queue = "training"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
image = "base"
argv = ["python", "fit.py"]
cwd = "/work"
` + extra
}

func TestATaskThatNamesWhereItRunsIsRefused(t *testing.T) {
	needs := `[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
min_total_memory_bytes = 11000000000
[tasks.execution.capacity]
cpu_millis = 4000
ram_bytes = 8589934592
[[tasks.execution.capacity.disks]]
reserve_bytes = 10737418240
`
	plain, err := Parse([]byte(placementTask(needs)))
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.Manifest.PlacementNamed(); err != nil {
		t.Fatalf("needs only: %v", err)
	}
	for extra, want := range map[string]string{
		"[tasks.execution.executor]\nnode = \"pve0\"\n":                                  `task "fit" names node "pve0"`,
		"[tasks.execution.executor]\nlabels = { site = \"pve0\" }\n":                     `task "fit" selects executors by labels site=pve0`,
		"store = \"windows-f\"\n":                                                        `task "fit" names store "windows-f"`,
		"[[tasks.execution.exclusive]]\nkind = \"gpu\"\ncount = 1\ndevice = \"GPU-0\"\n": `task "fit" names GPU GPU-0`,
		"[[tasks.execution.capacity.disks]]\nfilesystem = \"D:\"\nreserve_bytes = 1\n":   `task "fit" names filesystem "D:"`,
	} {
		v, err := Parse([]byte(placementTask(extra)))
		if err != nil {
			t.Fatalf("%q: %v", extra, err)
		}
		err = v.Manifest.PlacementNamed()
		if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "Kairo places every task") {
			t.Fatalf("%q: %v", extra, err)
		}
	}
}

func TestAGangRankThatNamesWhereItRunsIsRefused(t *testing.T) {
	v, err := Parse([]byte(placementTask(`[tasks.execution.gang]
size = 2
[[tasks.execution.gang.ranks]]
rank = 1
[tasks.execution.gang.ranks.executor]
labels = { environment = "windows" }
`)))
	if err != nil {
		t.Fatal(err)
	}
	if err := v.Manifest.PlacementNamed(); err == nil || !strings.Contains(err.Error(), `task "fit" gang rank 1 selects executors by labels environment=windows`) {
		t.Fatalf("rank: %v", err)
	}
}
