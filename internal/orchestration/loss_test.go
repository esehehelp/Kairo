package orchestration

import (
	"strings"
	"testing"
)

func TestParseContinueAfterLoss(t *testing.T) {
	spec := func(execution string) string {
		return `schema_version = 1
[project]
name = "p"
[[tasks]]
name = "train"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["train"]
cwd = "/work"
` + execution
	}
	parsed, err := Parse([]byte(spec("checkpointable = true\ncontinue_after_loss = true\n")))
	if err != nil {
		t.Fatal(err)
	}
	if !parsed.Manifest.Tasks[0].Execution.ContinueAfterLoss || !strings.Contains(string(parsed.Normalized), `"continue_after_loss":true`) {
		t.Fatalf("continue_after_loss not kept: %s", parsed.Normalized)
	}
	plain, err := Parse([]byte(spec("checkpointable = true\n")))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(plain.Normalized), "continue_after_loss") {
		t.Fatalf("continue_after_loss in a spec that does not set it: %s", plain.Normalized)
	}
	if _, err := Parse([]byte(spec("continue_after_loss = true\n"))); err == nil || !strings.Contains(err.Error(), "continue_after_loss") {
		t.Errorf("not checkpointable: %v", err)
	}
	if _, err := Parse([]byte(spec("checkpointable = true\ncontinue_after_loss = true\n[tasks.execution.gang]\nsize = 2\n"))); err != nil {
		t.Errorf("a gang: %v", err)
	}
}

func TestParseContinueAfterFailure(t *testing.T) {
	spec := func(execution string) string {
		return `schema_version = 1
[project]
name = "p"
[[tasks]]
name = "train"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["train"]
cwd = "/work"
` + execution
	}
	parsed, err := Parse([]byte(spec("checkpointable = true\ncontinue_after_failure = 3\n")))
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Manifest.Tasks[0].Execution.ContinueAfterFailure != 3 || !strings.Contains(string(parsed.Normalized), `"continue_after_failure":3`) {
		t.Fatalf("continue_after_failure not kept: %s", parsed.Normalized)
	}
	if plain, err := Parse([]byte(spec("checkpointable = true\n"))); err != nil || strings.Contains(string(plain.Normalized), "continue_after_failure") {
		t.Fatalf("continue_after_failure in a spec that does not set it: %s %v", plain.Normalized, err)
	}
	for _, bad := range []string{
		"continue_after_failure = 3\n",
		"checkpointable = true\ncontinue_after_failure = -1\n",
		"checkpointable = true\ncontinue_after_failure = 101\n",
		"checkpointable = true\ncontinue_after_failure = 3\n[tasks.execution.gang]\nsize = 2\n",
	} {
		if _, err := Parse([]byte(spec(bad))); err == nil || !strings.Contains(err.Error(), "continue_after_failure") {
			t.Errorf("%q: %v", bad, err)
		}
	}
}
