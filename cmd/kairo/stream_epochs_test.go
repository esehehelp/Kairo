package main

import (
	"encoding/json"
	"strings"
	"testing"

	"kairo/internal/loader"
	"kairo/internal/store/data"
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

func TestARunningTaskSaysHowItsSourcesAreRead(t *testing.T) {
	attempt := "att"
	running := taskStatus{State: "running", Executions: []taskExecution{{State: "started", AttemptID: &attempt,
		StreamEpochs: map[string]map[string]int64{"mix": {"news": 3}},
		StreamSources: map[string][]loader.SourceStatus{"mix": {
			{Source: "news", Epoch: 3, Read: 2000, EpochRecords: 637, Given: 100, Outputs: 100, Distinct: 637, PlannedEpochs: 212},
			{Source: "web", Epoch: 0, Read: 900, EpochRecords: 100000, Given: 50, Outputs: 50, Distinct: 900, PlannedEpochs: 0.04},
		}, "kept": {
			{Source: "fineweb", Epoch: 31, Read: 31800, EpochRecords: 1000, Given: 10, Outputs: 1, Distinct: 100},
		}}}}}
	want := "stream kept each output of fineweb given ~31.8 times; stream mix repeats: news in epoch 3, news 212 epochs by the end, each output of news given ~3.14 times"
	if got := taskNote(running); got != want {
		t.Fatalf("note %q\nwant %q", got, want)
	}
}

func TestAnApplySaysHowEachSourceWillBeRead(t *testing.T) {
	got := streamPlansText([]data.StreamPlan{{Task: "train", Stream: "mix", Records: 22000000, Stages: true, Sources: []data.SourcePlan{
		{Source: "news", Weight: 1, Share: 0.004, Files: 1, Counted: 1, EpochRecords: 637, Read: 88000, Epochs: 138.15},
		{Source: "jesc", Weight: 10, Share: 0.04, Files: 3, Counted: 2, Read: 880000},
	}}})
	for _, want := range []string{"stream mix, read by task train for 22000000 records:", "news", "138.15", "2 of 3 files counted", "each record read is taken to give one"} {
		if !strings.Contains(got, want) {
			t.Fatalf("%q not in\n%s", want, got)
		}
	}
}
