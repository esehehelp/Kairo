package main

import (
	"encoding/json"
	"testing"
)

func TestARunningTaskWhoseStreamRepeatsSaysSo(t *testing.T) {
	attempt := "att"
	running := taskStatus{State: "running", Executions: []taskExecution{{State: "started", AttemptID: &attempt,
		Progress:     json.RawMessage(`{"unit":"step","current":120,"total":1000}`),
		StreamEpochs: map[string]map[string]int64{"mix": {"web": 3, "wiki": 50, "books": 1}, "eval": {"dev": 2}}}}}
	want := "120/1000 step; stream eval repeats: dev in epoch 2; stream mix repeats: wiki in epoch 50, 3 sources past their first"
	if got := taskNote(running); got != want {
		t.Fatalf("note %q\nwant %q", got, want)
	}
	running.Executions[0].Progress = nil
	if got := taskNote(running); got != want[len("120/1000 step; "):] {
		t.Fatalf("without progress %q", got)
	}
	running.Executions[0].StreamEpochs = nil
	if got := taskNote(running); got != "" {
		t.Fatalf("a stream in its first epoch %q", got)
	}
}
