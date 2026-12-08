package orchestration

import (
	"strings"
	"testing"
)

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

func TestSpecWithoutEnvKeepsItsDigests(t *testing.T) {
	for _, c := range []struct {
		source, spec string
		tasks        map[string]string
	}{
		{validManifest(), "b71c2d227d31c5d0618595b109337d4c53e14c055633d5ee7af9d184cb61395e", map[string]string{
			"prepare": "9b1f12b59c4be5208d41bb4265417f74d26bb59e3f1bf733b2f2b3e95b12eddd",
			"train":   "ad5cae9287c68ca5b12dee75f177c1e30dbc258c644e5f499df31811dbca3bf7",
		}},
		{gangDigestManifest, "0f722a72a9fed0faea9805ea8ea6be3db2fc8077f974674b958c4c5c7164d5d1", map[string]string{
			"ddp": "1504b05e301c74a17ee80419391b3e6e20a2db457758bfab0c4af126d5fd6919",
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
