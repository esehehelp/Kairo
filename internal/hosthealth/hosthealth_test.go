package hosthealth

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeReport(t *testing.T, path string, r Report) {
	t.Helper()
	body, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestAReportIsReadOnceUntilItChangesAndOnlyInTheFormatThisBuildKnows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "host-health.json")
	var logs bytes.Buffer
	c := &Cache{Path: path, Build: func() string { return "aaaaaaaaaaaa" }, Logger: func() *slog.Logger { return slog.New(slog.NewTextHandler(&logs, nil)) }}
	if _, err := c.Report(); err == nil || !strings.Contains(err.Error(), "kairo agent setup") {
		t.Fatalf("no report: %v", err)
	}
	at := time.Now().UTC().Format(time.RFC3339Nano)
	writeReport(t, path, Report{Format: Format, Build: "aaaaaaaaaaaa", WrittenAt: at, LVS: &Reading{At: at, Output: json.RawMessage(`{"report":[]}`)}})
	r, err := c.Report()
	if err != nil || r.LVS == nil || strings.Contains(logs.String(), "another build") {
		t.Fatalf("a report of this build: %+v %v\n%s", r, err, logs.String())
	}
	if age, err := r.LVS.Age(time.Now()); err != nil || age < 0 || age > time.Minute {
		t.Fatalf("age %s %v", age, err)
	}
	if err := os.WriteFile(path, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Hour)
	if err := os.Chtimes(path, future, future); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Report(); err == nil {
		t.Fatal("a broken report taken")
	}
	writeReport(t, path, Report{Format: Format + 1, Build: "aaaaaaaaaaaa", WrittenAt: at, LVS: &Reading{At: at}})
	later := future.Add(time.Hour)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatal(err)
	}
	if r, err := c.Report(); err == nil || r.LVS != nil || !strings.Contains(err.Error(), "does not read") {
		t.Fatalf("a report of another format: %+v %v", r, err)
	}
	for i := range 2 {
		writeReport(t, path, Report{Format: Format, Build: "bbbbbbbbbbbb", WrittenAt: at})
		next := later.Add(time.Duration(i+1) * time.Hour)
		if err := os.Chtimes(path, next, next); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Report(); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(logs.String(), "another build"); n != 1 || !strings.Contains(logs.String(), "host_health_build=bbbbbbbbbbbb") {
		t.Fatalf("another build said %d times:\n%s", n, logs.String())
	}
}

func TestWhatWasSaidOnceIsSaidAgainOnceForgotten(t *testing.T) {
	var logs bytes.Buffer
	c := &Cache{Logger: func() *slog.Logger { return slog.New(slog.NewTextHandler(&logs, nil)) }}
	c.SayOnce("lvs stale", "stale")
	c.SayOnce("lvs stale", "stale")
	c.SayOnce("disk sda", "disk")
	c.Forget("lvs ")
	c.SayOnce("lvs stale", "stale")
	c.SayOnce("disk sda", "disk")
	if n, m := strings.Count(logs.String(), "msg=stale"), strings.Count(logs.String(), "msg=disk"); n != 2 || m != 1 {
		t.Fatalf("stale said %d times, disk %d:\n%s", n, m, logs.String())
	}
}

func TestAReadingFromAfterNowIsNotFresh(t *testing.T) {
	now := time.Now()
	for _, c := range []struct {
		at    time.Time
		fresh bool
	}{{now.Add(-10 * time.Second), true}, {now.Add(-time.Hour), false}, {now.Add(30 * time.Second), true}, {now.Add(10 * time.Minute), false}} {
		r := &Reading{At: c.at.UTC().Format(time.RFC3339Nano)}
		if _, err := r.Fresh(now, time.Minute); (err == nil) != c.fresh {
			t.Fatalf("read at %s: %v, want fresh %v", c.at.Sub(now), err, c.fresh)
		}
	}
}

func TestAReportPutInPlaceByRenameIsReadAgainThoughOfTheSameSizeAndTime(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "host-health.json")
	c := &Cache{Path: path, Build: func() string { return "a" }, Logger: func() *slog.Logger { return slog.New(slog.DiscardHandler) }}
	stamp := time.Now().Add(-time.Hour).Truncate(time.Second)
	put := func(build string) {
		t.Helper()
		next := filepath.Join(dir, "next")
		writeReport(t, next, Report{Format: Format, Build: build})
		if err := os.Chtimes(next, stamp, stamp); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(next, path); err != nil {
			t.Fatal(err)
		}
	}
	put("x")
	if r, err := c.Report(); err != nil || r.Build != "x" {
		t.Fatalf("%+v %v", r, err)
	}
	put("y")
	if r, err := c.Report(); err != nil || r.Build != "y" {
		t.Fatalf("a report renamed into place of the same size and time not read again: %+v %v", r, err)
	}
}
