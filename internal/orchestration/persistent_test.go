package orchestration

import (
	"strings"
	"testing"
)

func persistentTask(extra string) string {
	return `schema_version = 1
[project]
name = "infer"
[[tasks]]
name = "serve"
queue = "serve"
depends_on = []
policy = "Persistent@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "serve.py"]
cwd = "/work"
` + extra + `
[tasks.execution.executor]
labels = { environment = "linux" }
`
}

// A persistent task is killed and started again, never suspended, never
// ends, and runs on one node: what says otherwise is refused.
func TestAPersistentTaskIsKilledNeverSuspended(t *testing.T) {
	if _, err := Parse([]byte(persistentTask(""))); err != nil {
		t.Fatal(err)
	}
	for _, extra := range []string{
		"checkpointable = true",
		"checkpointable = true\npreemptible = true",
		"checkpointable = true\ncontinue_after_loss = true",
		`finish_by = "2026-12-01T00:00:00+09:00"`,
		"regenerable = true",
	} {
		if _, err := Parse([]byte(persistentTask(extra))); err == nil || !strings.Contains(err.Error(), PolicyPersistent) {
			t.Fatalf("%q: %v", extra, err)
		}
	}
}

// Nothing can wait for a persistent task: it never succeeds.
func TestNothingDependsOnAPersistentTask(t *testing.T) {
	source := persistentTask("") + `
[[tasks]]
name = "eval"
queue = "eval"
depends_on = ["serve"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "eval.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "linux" }
`
	if _, err := Parse([]byte(source)); err == nil || !strings.Contains(err.Error(), "never succeeds") {
		t.Fatalf("depends on a persistent task: %v", err)
	}
}

// A priority is no longer read: it is warned of, and in no digest.
func TestAPriorityIsWarnedOfAndInNoDigest(t *testing.T) {
	plain, err := Parse([]byte(persistentTask("")))
	if err != nil {
		t.Fatal(err)
	}
	with, err := Parse([]byte(persistentTask("priority = 7")))
	if err != nil {
		t.Fatal(err)
	}
	if len(with.Warnings) != 1 || !strings.Contains(with.Warnings[0], "priority is no longer used") || len(plain.Warnings) != 0 {
		t.Fatalf("warnings: %v / %v", with.Warnings, plain.Warnings)
	}
	if with.Digest != plain.Digest || with.TaskDigests["serve"] != plain.TaskDigests["serve"] || strings.Contains(string(with.Normalized), "priority") {
		t.Fatalf("the priority is in the declaration: %s", with.Normalized)
	}
}
