package datainput

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
)

type Input struct {
	Name       string `toml:"name" json:"name"`
	Task       string `toml:"task" json:"task,omitempty"`
	Data       string `toml:"data" json:"data,omitempty"`
	Object     string `toml:"object" json:"object,omitempty"`
	Checkpoint string `toml:"checkpoint" json:"checkpoint,omitempty"`
}

const LatestCheckpoint = "latest"

var checkpointPattern = regexp.MustCompile(`^cmd_[0-9a-f]{32}$`)

const MaxInputs = 32

var namePattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,63}$`)

func EnvName(name string) string { return "KAIRO_INPUT_" + strings.ToUpper(name) }

func Validate(inputs []Input, taskAllowed bool) error {
	if len(inputs) > MaxInputs {
		return fmt.Errorf("at most %d inputs, not %d", MaxInputs, len(inputs))
	}
	seen := map[string]bool{}
	for i := range inputs {
		in := &inputs[i]
		in.Name, in.Task, in.Data, in.Object, in.Checkpoint = strings.TrimSpace(in.Name), strings.TrimSpace(in.Task), strings.TrimSpace(in.Data), strings.TrimSpace(in.Object), strings.TrimSpace(in.Checkpoint)
		if !namePattern.MatchString(in.Name) {
			return fmt.Errorf("input %d: name %q is not a letter then letters, digits and _ (64 at most)", i, in.Name)
		}
		key := strings.ToUpper(in.Name)
		if seen[key] {
			return fmt.Errorf("input %q is named twice", in.Name)
		}
		seen[key] = true
		sources := 0
		for _, v := range []string{in.Task, in.Data, in.Object} {
			if v != "" {
				sources++
			}
		}
		if sources != 1 {
			return fmt.Errorf("input %q names exactly one of task, data and object", in.Name)
		}
		if in.Task != "" && !taskAllowed {
			return fmt.Errorf("input %q: task inputs are for tasks of a project (kairo project apply)", in.Name)
		}
		if in.Checkpoint != "" && in.Task == "" {
			return fmt.Errorf("input %q: checkpoint is a checkpoint of the task it names (task = \"...\")", in.Name)
		}
		if in.Checkpoint != "" && in.Checkpoint != LatestCheckpoint && !checkpointPattern.MatchString(in.Checkpoint) {
			return fmt.Errorf("input %q: checkpoint %q is neither %q nor a checkpoint's command id (cmd_ and 32 hex digits)", in.Name, in.Checkpoint, LatestCheckpoint)
		}
		for _, v := range []string{in.Task, in.Data, in.Object} {
			if len(v) > 200 || strings.ContainsFunc(v, unicode.IsControl) {
				return fmt.Errorf("input %q: %q is not a name", in.Name, v)
			}
		}
	}
	return nil
}
