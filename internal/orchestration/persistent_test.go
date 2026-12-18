package orchestration

import (
	"strings"
	"testing"
)

func persistentTaskPolicy(policy, extra string) string {
	return `schema_version = 1
[project]
name = "infer"
[[tasks]]
name = "serve"
queue = "serve"
depends_on = []
policy = "` + policy + `"
[tasks.execution]
schema_version = 2
argv = ["python", "serve.py"]
cwd = "/work"
` + extra + `
[tasks.execution.executor]
labels = { environment = "linux" }
`
}

func persistentTask(extra string) string {
	return persistentTaskPolicy(PolicyPersistent, extra)
}

func TestAPersistentTaskIsKilledNeverSuspended(t *testing.T) {
	for _, policy := range []string{PolicyPersistent, PolicyPersistentStrong} {
		if _, err := Parse([]byte(persistentTaskPolicy(policy, ""))); err != nil {
			t.Fatalf("%s: %v", policy, err)
		}
		for _, extra := range []string{
			"checkpointable = true",
			"checkpointable = true\npreemptible = true",
			"checkpointable = true\ncontinue_after_loss = true",
			"checkpointable = true\ncontinue_after_failure = 2",
			`start_by = "2026-12-01T00:00:00+09:00"`,
			`finish_by = "2026-12-01T00:00:00+09:00"`,
			"regenerable = true",
		} {
			if _, err := Parse([]byte(persistentTaskPolicy(policy, extra))); err == nil || !strings.Contains(err.Error(), policy) {
				t.Fatalf("%s %q: %v", policy, extra, err)
			}
		}
		withRebuild := strings.Replace(persistentTaskPolicy(policy, ""), "[tasks.execution]", "rebuild_when = [\"uv.lock\"]\n[tasks.execution]\nsource = \"code\"", 1)
		withRebuild = strings.Replace(withRebuild, "[[tasks]]", "[sources.code]\npaths = [\"serve.py\"]\n[[tasks]]", 1)
		if _, err := Parse([]byte(withRebuild)); err == nil || !strings.Contains(err.Error(), "rebuild_when") {
			t.Fatalf("%s rebuild_when: %v", policy, err)
		}
		spaced := strings.Replace(withRebuild, `policy = "`+policy+`"`, `policy = " `+policy+` "`, 1)
		if _, err := Parse([]byte(spaced)); err == nil || !strings.Contains(err.Error(), "rebuild_when") {
			t.Fatalf("%q rebuild_when: %v", " "+policy+" ", err)
		}
		withGang := persistentTaskPolicy(policy, "") + "\n[tasks.execution.gang]\nsize = 2\n"
		if _, err := Parse([]byte(withGang)); err == nil || !strings.Contains(err.Error(), "not a gang") {
			t.Fatalf("%s gang: %v", policy, err)
		}
	}
}

func TestNothingDependsOnAPersistentTask(t *testing.T) {
	for _, policy := range []string{PolicyPersistent, PolicyPersistentStrong} {
		source := persistentTaskPolicy(policy, "") + `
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
		if _, err := Parse([]byte(source)); err == nil || !strings.Contains(err.Error(), "never succeeds") || !strings.Contains(err.Error(), policy) {
			t.Fatalf("%s depends on a persistent task: %v", policy, err)
		}
	}
}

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

func TestOnlyAPersistentTaskDeclaresItsOutputsDurable(t *testing.T) {
	for _, policy := range []string{PolicyPersistent, PolicyPersistentStrong} {
		validated, err := Parse([]byte(persistentTaskPolicy(policy, "durable_outputs = true")))
		if err != nil {
			t.Fatalf("%s: %v", policy, err)
		}
		if !validated.Manifest.Tasks[0].Execution.DurableOutputs {
			t.Fatalf("%s: durable_outputs not kept", policy)
		}
	}
	source := strings.Replace(persistentTask("durable_outputs = true"), `policy = "Persistent@v1"`, `policy = "RunToCompletion@v1"`, 1)
	if _, err := Parse([]byte(source)); err == nil || !strings.Contains(err.Error(), "durable_outputs is for a persistent task") {
		t.Fatalf("durable_outputs on a task that runs to completion: %v", err)
	}
}

func TestPersistentStrongChangesOnlyThePolicyInNormalizedManifest(t *testing.T) {
	weak, err := Parse([]byte(persistentTaskPolicy(PolicyPersistent, "")))
	if err != nil {
		t.Fatal(err)
	}
	strong, err := Parse([]byte(persistentTaskPolicy(PolicyPersistentStrong, "")))
	if err != nil {
		t.Fatal(err)
	}
	if weak.TaskDigests["serve"] == strong.TaskDigests["serve"] {
		t.Fatal("weak and strong persistent task digests must differ")
	}
	wantStrong := strings.Replace(string(weak.Normalized), `"policy":"Persistent@v1"`, `"policy":"PersistentStrong@v1"`, 1)
	if string(strong.Normalized) != wantStrong {
		t.Fatalf("normalized strong manifest:\ngot:  %s\nwant: %s", strong.Normalized, wantStrong)
	}
}
