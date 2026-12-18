package hosthealth

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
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

func TestTheWriterReadsEachDisksSmartctlAndTheKernelsEventsEveryWhileOfTheirOwn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "host-health.json")
	now := time.Unix(1_800_000_000, 0)
	disks := []string{"sda", "nvme0n1"}
	smart := map[string]int{}
	kernel := 0
	w := &Writer{Path: path, LVSEvery: 15 * time.Second, SmartEvery: 10 * time.Minute, KernelEvery: 5 * time.Minute, Now: func() time.Time { return now },
		Run:   func(context.Context, string, ...string) ([]byte, error) { return []byte(`{"report":[]}`), nil },
		Disks: func() []string { return disks },
		Smart: func(_ context.Context, disk string) ([]byte, error) {
			smart[disk]++
			if disk == "sda" {
				return []byte(`{"smartctl":{"exit_status":2}}`), errors.New("exit status 2")
			}
			return []byte(`{"smart_status":{"passed":true}}`), nil
		},
		Kernel: func(context.Context, time.Time) (json.RawMessage, error) {
			kernel++
			return json.RawMessage(`{"sda":[{"at":"2026-12-18T00:00:00Z","text":"I/O error"}]}`), nil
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
	if smart["sda"] != 1 || smart["nvme0n1"] != 1 || kernel != 1 || r.Kernel == nil || r.Kernel.Error != "" || len(r.Disks) != 2 {
		t.Fatalf("first: smart %v, kernel %d, report %+v", smart, kernel, r)
	}
	if d := r.Disks["sda"]; d.Error != "exit status 2" || string(d.Output) != `{"smartctl":{"exit_status":2}}` {
		t.Fatalf("a smartctl that failed keeps what it said: %+v", d)
	}
	now = now.Add(6 * time.Minute)
	if err := w.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if smart["sda"] != 1 || kernel != 2 {
		t.Fatalf("six minutes on: smart %v, kernel %d", smart, kernel)
	}
	now = now.Add(5 * time.Minute)
	disks = []string{"nvme0n1"}
	if err := w.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r = read(); smart["nvme0n1"] != 2 || smart["sda"] != 1 || r.Disks["sda"] != nil || r.Disks["nvme0n1"] == nil {
		t.Fatalf("eleven minutes on, sda gone: smart %v, disks %v", smart, r.Disks)
	}
}

func TestLvssReadingKeepsBeingWrittenAndTheWriterIsReadyWhileADiskHangs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "host-health.json")
	read := func() Report {
		t.Helper()
		var r Report
		if body, err := os.ReadFile(path); err == nil {
			_ = json.Unmarshal(body, &r)
		}
		return r
	}
	var lvsRead atomic.Int64
	hang, entered := make(chan struct{}), make(chan struct{}, 1)
	ready := make(chan struct{}, 1)
	w := &Writer{Path: path, LVSEvery: 10 * time.Millisecond, SmartEvery: time.Hour, KernelEvery: time.Hour, Tick: 10 * time.Millisecond,
		Run: func(context.Context, string, ...string) ([]byte, error) {
			lvsRead.Add(1)
			return []byte(`{"report":[]}`), nil
		},
		Disks: func() []string { return []string{"sdz"} },
		Smart: func(ctx context.Context, disk string) ([]byte, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-hang:
			case <-ctx.Done():
			}
			return nil, errors.New("timed out")
		},
		Ready: func() { ready <- struct{}{} }}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Keep(ctx) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("smartctl never began")
	}
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("not ready while a disk hangs")
	}
	before := lvsRead.Load()
	deadline := time.Now().Add(5 * time.Second)
	for lvsRead.Load() < before+5 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if lvsRead.Load() < before+5 {
		t.Fatalf("lvs read %d times while a disk hung", lvsRead.Load()-before)
	}
	if age, err := read().LVS.Age(time.Now()); err != nil || age > 2*time.Second {
		t.Fatalf("lvs's reading is %s old while a disk hangs: %v", age, err)
	}
	close(hang)
	cancel()
	<-done
}
