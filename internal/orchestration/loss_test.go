package orchestration

import (
	"strings"
	"testing"
	"time"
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

func TestParseCheckpointKeepLastAndInterval(t *testing.T) {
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
	parsed, err := Parse([]byte(spec("checkpointable = true\ncheckpoint_keep_last = 3\ncheckpoint_interval = \"90m\"\n")))
	if err != nil {
		t.Fatal(err)
	}
	execution := parsed.Manifest.Tasks[0].Execution
	if execution.CheckpointKeepLast != 3 || execution.CheckpointInterval != "1h30m0s" ||
		!strings.Contains(string(parsed.Normalized), `"checkpoint_keep_last":3`) || !strings.Contains(string(parsed.Normalized), `"checkpoint_interval":"1h30m0s"`) {
		t.Fatalf("not kept: %+v %s", execution, parsed.Normalized)
	}
	if plain, err := Parse([]byte(spec("checkpointable = true\n"))); err != nil || strings.Contains(string(plain.Normalized), "checkpoint_keep_last") || strings.Contains(string(plain.Normalized), "checkpoint_interval") {
		t.Fatalf("set in a spec that does not set them: %s %v", plain.Normalized, err)
	}
	for _, bad := range []struct{ spec, field string }{
		{"checkpoint_keep_last = 3\n", "checkpoint_keep_last"},
		{"checkpointable = true\ncheckpoint_keep_last = -1\n", "checkpoint_keep_last"},
		{"checkpointable = true\ncheckpoint_keep_last = 10001\n", "checkpoint_keep_last"},
		{"checkpointable = true\ncheckpoint_keep_last = 3\n[tasks.execution.gang]\nsize = 2\n", "checkpoint_keep_last"},
		{"checkpoint_interval = \"30m\"\n", "checkpoint_interval"},
		{"checkpointable = true\ncheckpoint_interval = \"30s\"\n", "checkpoint_interval"},
		{"checkpointable = true\ncheckpoint_interval = \"often\"\n", "checkpoint_interval"},
	} {
		if _, err := Parse([]byte(spec(bad.spec))); err == nil || !strings.Contains(err.Error(), bad.field) {
			t.Errorf("%q: %v", bad.spec, err)
		}
	}
}

func TestParseOnFailure(t *testing.T) {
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
	parsed, err := Parse([]byte(spec("checkpointable = true\n[tasks.execution.on_failure]\nbackoff = \" 30s \"\nmax_backoff = \"10m\"\nexit_codes = [139, 1, 1]\nignore_exit_codes = [2]\nmax_total = 20\n")))
	if err != nil {
		t.Fatal(err)
	}
	got := parsed.Manifest.Tasks[0].Execution.OnFailure
	if got == nil || got.Backoff != "30s" || got.MaxBackoff != "10m" || len(got.ExitCodes) != 2 || got.ExitCodes[0] != 1 || got.MaxTotal != 20 {
		t.Fatalf("on_failure %+v", got)
	}
	if backoff, most := got.Delays(); backoff != 30*time.Second || most != 10*time.Minute {
		t.Fatalf("delays %s %s", backoff, most)
	}
	for _, bad := range []string{
		"[tasks.execution.on_failure]\nbackoff = \"30s\"\n",
		"checkpointable = true\ncontinue_after_failure = 3\n[tasks.execution.on_failure]\nbackoff = \"30s\"\n",
		"checkpointable = true\n[tasks.execution.on_failure]\nbackoff = \"soon\"\n",
		"checkpointable = true\n[tasks.execution.on_failure]\nbackoff = \"48h\"\n",
		"checkpointable = true\n[tasks.execution.on_failure]\nmax_backoff = \"10m\"\n",
		"checkpointable = true\n[tasks.execution.on_failure]\nbackoff = \"10m\"\nmax_backoff = \"1m\"\n",
		"checkpointable = true\n[tasks.execution.on_failure]\nexit_codes = [0]\n",
		"checkpointable = true\n[tasks.execution.on_failure]\nexit_codes = [1]\nignore_exit_codes = [1]\n",
		"checkpointable = true\n[tasks.execution.on_failure]\nmax_without_progress = 101\n",
		"checkpointable = true\n[tasks.execution.on_failure]\nmax_total = -1\n",
	} {
		if _, err := Parse([]byte(spec(bad))); err == nil || !strings.Contains(err.Error(), "on_failure") && !strings.Contains(err.Error(), "continue_after_failure") {
			t.Errorf("%q: %v", bad, err)
		}
	}
}

func TestComputeCapabilities(t *testing.T) {
	for _, c := range []struct {
		have, need string
		below      bool
	}{{"6.1", "7.0", true}, {"7.0", "7.0", false}, {"8.6", "7.5", false}, {"7.5", "8.0", true}, {"", "7.0", false}, {"8.6", "", false}, {"12.0", "8.9", false}} {
		if got := ComputeCapabilityBelow(c.have, c.need); got != c.below {
			t.Errorf("%q below %q: %v", c.have, c.need, got)
		}
	}
	for _, bad := range []string{"7", "seven", "7.", ".5", "7.0.1"} {
		if ValidComputeCapability(bad) {
			t.Errorf("%q taken for a compute capability", bad)
		}
	}
}
