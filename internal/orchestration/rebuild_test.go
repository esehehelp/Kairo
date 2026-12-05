package orchestration

import (
	"slices"
	"strings"
	"testing"
)

func TestRebuildWhenNamesPathsOfTheTasksSource(t *testing.T) {
	spec := func(task string) string {
		return `schema_version = 1
[project]
name = "p"
[sources.code]
paths = ["src", "uv.lock"]
[defaults]
queue = "q"
policy = "RunToCompletion@v1"
[defaults.execution]
schema_version = 2
argv = ["run"]
cwd = "src"

[[tasks]]
name = "env"
` + task
	}
	parsed, err := Parse([]byte(spec("rebuild_when = [\"uv.lock\", \"src/\"]\n[tasks.execution]\nsource = \"code\"\n")))
	if err != nil {
		t.Fatal(err)
	}
	if got := parsed.Manifest.Tasks[0].RebuildWhen; !slices.Equal(got, []string{"src", "uv.lock"}) {
		t.Fatalf("rebuild_when %v", got)
	}
	for want, task := range map[string]string{
		"it runs in none":           "rebuild_when = [\"uv.lock\"]\n",
		"is not a path inside":      "rebuild_when = [\"../uv.lock\"]\n[tasks.execution]\nsource = \"code\"\n",
		"names \"uv.lock\" twice":   "rebuild_when = [\"uv.lock\", \"./uv.lock\"]\n[tasks.execution]\nsource = \"code\"\n",
		"a persistent task":         "policy = \"Persistent@v1\"\nrebuild_when = [\"uv.lock\"]\n[tasks.execution]\nsource = \"code\"\n",
		"not a path inside its src": "rebuild_when = [\"/etc\"]\n[tasks.execution]\nsource = \"code\"\n",
	} {
		_, err := Parse([]byte(spec(task)))
		if want == "not a path inside its src" {
			want = "is not a path inside its source"
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%q: %v, want %q", task, err, want)
		}
	}
}
