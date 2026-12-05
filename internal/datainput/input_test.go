package datainput

import (
	"strings"
	"testing"
)

func TestACheckpointIsOfATaskAndLatestOrACommandID(t *testing.T) {
	for _, in := range []Input{
		{Name: "model", Task: "train", Checkpoint: "latest"},
		{Name: "model", Task: "train", Checkpoint: "cmd_" + strings.Repeat("ab", 16)},
	} {
		if err := Validate([]Input{in}, true); err != nil {
			t.Fatalf("%+v: %v", in, err)
		}
	}
	for want, in := range map[string]Input{
		"checkpoint of the task it names": {Name: "model", Data: "weights", Checkpoint: "latest"},
		"neither":                         {Name: "model", Task: "train", Checkpoint: "step-100"},
	} {
		if err := Validate([]Input{in}, true); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%+v: %v, want %q", in, err, want)
		}
	}
}
