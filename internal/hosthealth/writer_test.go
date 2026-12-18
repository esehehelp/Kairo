package hosthealth

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestTheWriterReadsLvsEveryWhileAndPutsWhatItSaidInTheReport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "host-health.json")
	now := time.Unix(1_800_000_000, 0)
	var ran int
	answer, fail := []byte(`{"report":[{"lv":[]}]}`), error(nil)
	w := &Writer{Path: path, LVSEvery: 15 * time.Second, LVSArgs: []string{"--reportformat", "json"}, Now: func() time.Time { return now },
		Run: func(_ context.Context, name string, args ...string) ([]byte, error) {
			if name != "lvs" || len(args) != 2 || args[1] != "json" {
				t.Fatalf("ran %s %q", name, args)
			}
			ran++
			return answer, fail
		}}
	read := func() Report {
		t.Helper()
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var r Report
		if err := json.Unmarshal(body, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	if err := w.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	r := read()
	if r.Format != Format || r.Build == "" || r.LVS == nil || string(r.LVS.Output) != string(answer) || r.LVS.At != now.UTC().Format(time.RFC3339Nano) || ran != 1 {
		t.Fatalf("report %+v, ran %d", r, ran)
	}
	now = now.Add(10 * time.Second)
	if err := w.Once(context.Background()); err != nil || ran != 1 {
		t.Fatalf("lvs read again within its while: %v %d", err, ran)
	}
	now = now.Add(5 * time.Second)
	fail = errors.New("exit status 5: no volume groups")
	if err := w.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r = read(); ran != 2 || r.LVS.Error != "exit status 5: no volume groups" || r.LVS.Output != nil {
		t.Fatalf("a failed lvs: %+v, ran %d", r.LVS, ran)
	}
	now, fail, answer = now.Add(15*time.Second), nil, []byte("not json")
	if err := w.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r = read(); r.LVS.Error == "" || r.LVS.Output != nil {
		t.Fatalf("an answer that is no JSON taken: %+v", r.LVS)
	}
	now, answer, fail = now.Add(15*time.Second), nil, &exec.Error{Name: "lvs", Err: exec.ErrNotFound}
	if err := w.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r = read(); r.LVS.Error != "" || string(r.LVS.Output) != `{"report":[]}` {
		t.Fatalf("a host without lvs: %+v", r.LVS)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 {
		t.Fatalf("files beside the report: %v %v", entries, err)
	}
}

func TestTheWriterSaysItIsReadyOnceItsFirstReportIsWritten(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "host-health.json")
	ready := make(chan struct{}, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &Writer{Path: path, LVSEvery: time.Millisecond, Ready: func() { ready <- struct{}{} },
		Run: func(context.Context, string, ...string) ([]byte, error) { return []byte(`{"report":[]}`), nil }}
	done := make(chan error, 1)
	go func() { done <- w.Keep(ctx) }()
	select {
	case <-ready:
		t.Fatal("ready before a report could be written")
	case <-time.After(1500 * time.Millisecond):
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("not ready after its report was written")
	}
	time.Sleep(2500 * time.Millisecond)
	cancel()
	<-done
	if len(ready) != 0 {
		t.Fatalf("ready said %d more times", len(ready))
	}
}
