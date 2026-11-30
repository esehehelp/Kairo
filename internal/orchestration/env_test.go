package orchestration

import (
	"strings"
	"testing"
)

// gangDigestManifest is a gang task without env.
const gangDigestManifest = `schema_version = 1
[project]
name = "gangs"
[[tasks]]
name = "ddp"
queue = "training"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["wsl-train"]
cwd = "/mnt/d/work"
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
[tasks.execution.gang]
size = 2
[[tasks.execution.gang.ranks]]
rank = 1
argv = ["linux-train"]
cwd = "/srv/work"
executor = { labels = { environment = "linux" } }
`

// The digests were computed before env existed (and again once priority was
// no longer read, issue #57: a task declared before is the same once read as
// now, store.sameAsReadNow): a spec without env must keep them, or every
// applied project would conflict with its own declaration.
func TestSpecWithoutEnvKeepsItsDigests(t *testing.T) {
	for _, c := range []struct {
		source, spec string
		tasks        map[string]string
	}{
		{validManifest(), "aae9eaf8b579983d3a4d59097306109b9d27f89464f6e8d3a77c53cadaf20fd8", map[string]string{
			"prepare": "c89e62acf454c81bb3ae038799d69d1431ec39c70fbc06323a898b4547c3b6d7",
			"train":   "8704b9d39dd956a684254b756c7139390baf406494017e3953ac53ce2d7724f1",
		}},
		{gangDigestManifest, "8632b887fd927e5f8dd3216472c2a175a44f8ce9792a54c88fa1b6c8e7edabd4", map[string]string{
			"ddp": "d02a7c2748b4255b8e6326edeb642c2b47e0728595c1f477155f4fc9b8713767",
		}},
	} {
		parsed, err := Parse([]byte(c.source))
		if err != nil {
			t.Fatal(err)
		}
		if parsed.Digest != c.spec {
			t.Fatalf("spec digest changed: %s\n%s", parsed.Digest, parsed.Normalized)
		}
		for name, digest := range c.tasks {
			if parsed.TaskDigests[name] != digest {
				t.Fatalf("task %q digest changed: %s", name, parsed.TaskDigests[name])
			}
		}
	}
}

func TestParseEnvMergesDefaultsKeyByKeyAndRankEnv(t *testing.T) {
	source := `schema_version = 1
[project]
name = "p"
[defaults]
queue = "q"
policy = "RunToCompletion@v1"
[defaults.execution]
schema_version = 2
argv = ["run"]
cwd = "/work"
[defaults.execution.env]
PYTHONUTF8 = "1"
HF_HOME = "D:/hf"

[[tasks]]
name = "a"
[tasks.execution.env]
HF_HOME = "/srv/hf"
OMP_NUM_THREADS = "4"
[tasks.execution.gang]
size = 2
[[tasks.execution.gang.ranks]]
rank = 1
env = { OMP_NUM_THREADS = "8" }

[[tasks]]
name = "b"
`
	parsed, err := Parse([]byte(source))
	if err != nil {
		t.Fatal(err)
	}
	a, b := parsed.Manifest.Tasks[0].Execution, parsed.Manifest.Tasks[1].Execution
	if len(a.Env) != 3 || a.Env["PYTHONUTF8"] != "1" || a.Env["HF_HOME"] != "/srv/hf" || a.Env["OMP_NUM_THREADS"] != "4" {
		t.Fatalf("task a env: %v", a.Env)
	}
	if len(b.Env) != 2 || b.Env["HF_HOME"] != "D:/hf" {
		t.Fatalf("task b env: %v", b.Env)
	}
	if rank := a.Gang.Ranks[0]; rank.Env["OMP_NUM_THREADS"] != "8" || len(rank.Env) != 1 {
		t.Fatalf("rank env: %v", rank.Env)
	}
	if !strings.Contains(string(parsed.Normalized), `"env":{"OMP_NUM_THREADS":"8"}`) {
		t.Fatalf("rank env missing from the normalized spec: %s", parsed.Normalized)
	}
}

func TestParseEnvValidation(t *testing.T) {
	task := func(gpu bool, env string) string {
		source := `schema_version = 1
[project]
name = "p"
[[tasks]]
name = "a"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["run"]
cwd = "/work"
`
		if gpu {
			source += "[[tasks.execution.exclusive]]\nkind = \"gpu\"\ncount = 1\n"
		}
		return source + env
	}
	for _, env := range []string{
		"[tasks.execution.env]\nKAIRO_TOKEN = \"x\"\n",
		"[tasks.execution.env]\nkairo_api_url = \"x\"\n",
		"[tasks.execution.env]\n\"A=B\" = \"x\"\n",
		"[tasks.execution.env]\n\" A\" = \"x\"\n",
		"[tasks.execution.env]\n\"\" = \"x\"\n",
		"[tasks.execution.env]\nA = 1\n",
		"[tasks.execution.gang]\nsize = 2\n[[tasks.execution.gang.ranks]]\nrank = 1\nenv = { KAIRO_GANG_RANK = \"0\" }\n",
	} {
		if _, err := Parse([]byte(task(false, env))); err == nil {
			t.Fatalf("accepted env %q", env)
		}
	}
	cuda := "[tasks.execution.env]\nCUDA_VISIBLE_DEVICES = \"-1\"\n"
	if _, err := Parse([]byte(task(true, cuda))); err == nil {
		t.Fatal("accepted CUDA_VISIBLE_DEVICES on a GPU task")
	}
	if _, err := Parse([]byte(task(false, cuda))); err != nil {
		t.Fatalf("CPU task cannot hide GPUs: %v", err)
	}
}
