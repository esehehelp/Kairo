package execution

import (
	"os"
	"testing"
)

func TestTheExecutionExampleParses(t *testing.T) {
	body, err := os.ReadFile("../../examples/execution.toml")
	if err != nil {
		t.Fatal(err)
	}
	v, err := Parse(body)
	if err != nil {
		t.Fatal(err)
	}
	if m := v.Manifest; m.Project != "example-train" || m.Queue != "training" || m.Task != "pretrain" || len(m.Argv) == 0 {
		t.Fatalf("manifest %+v", m)
	}
}
