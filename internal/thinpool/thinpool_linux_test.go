package thinpool

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/hosthealth"
)

func TestAnAgentThatIsNotRootReadsItsThinPoolsFromHostHealthWhileTheyAreFresh(t *testing.T) {
	path := hosthealth.Shared().Path
	t.Cleanup(func() { ReadFromHostHealth(false); hosthealth.Shared().Path = path })
	ReadFromHostHealth(true)
	file := filepath.Join(t.TempDir(), "host-health.json")
	hosthealth.Shared().Path = file
	write := func(at time.Time, stamp time.Time) {
		t.Helper()
		body, err := json.Marshal(hosthealth.Report{Format: hosthealth.Format, WrittenAt: at.Format(time.RFC3339Nano),
			LVS: &hosthealth.Reading{At: at.Format(time.RFC3339Nano), Output: json.RawMessage(lvsReport)}})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, body, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(file, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	write(now.UTC(), now)
	u, err := Read(context.Background(), "pve/data")
	at := u.At
	u.At = time.Time{}
	if want, _ := Parse("pve/data", "66940387328 47.15 2.55"); err != nil || u != want || !at.Equal(now) {
		t.Fatalf("a fresh report: %+v read at %s, %v", u, at, err)
	}
	if h, err := Health(context.Background(), "pve/sick"); err != nil || h != "metadata_read_only" {
		t.Fatalf("health %q %v", h, err)
	}
	if v, err := Volumes(context.Background(), "pve/data"); err != nil || !strings.Contains(v, "vm-100-disk-0 200 25.00") {
		t.Fatalf("volumes %q %v", v, err)
	}
	write(now.Add(-time.Minute).UTC(), now.Add(time.Second))
	if _, err := Read(context.Background(), "pve/data"); err == nil || !strings.Contains(err.Error(), "ago, more than") {
		t.Fatalf("a stale report: %v", err)
	}
	if got := Cap(context.Background(), file, 1<<40); got != 1<<40 {
		t.Fatalf("a stale report capped the free space: %d", got)
	}
}

func TestAThinPoolsLapseIsSaidAgainAfterAGoodReading(t *testing.T) {
	path, logger := hosthealth.Shared().Path, hosthealth.Shared().Logger
	t.Cleanup(func() { ReadFromHostHealth(false); hosthealth.Shared().Path, hosthealth.Shared().Logger = path, logger })
	ReadFromHostHealth(true)
	var logs bytes.Buffer
	hosthealth.Shared().Logger = func() *slog.Logger { return slog.New(slog.NewTextHandler(&logs, nil)) }
	hosthealth.Shared().Forget("lvs ")
	file := filepath.Join(t.TempDir(), "host-health.json")
	hosthealth.Shared().Path = file
	stamp := time.Now()
	write := func(at time.Time) {
		t.Helper()
		body, _ := json.Marshal(hosthealth.Report{Format: hosthealth.Format, LVS: &hosthealth.Reading{At: at.UTC().Format(time.RFC3339Nano), Output: json.RawMessage(lvsReport)}})
		if err := os.WriteFile(file, body, 0o644); err != nil {
			t.Fatal(err)
		}
		stamp = stamp.Add(time.Second)
		if err := os.Chtimes(file, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	write(time.Now().Add(-time.Minute))
	Read(context.Background(), "pve/data")
	Read(context.Background(), "pve/data")
	write(time.Now())
	if _, err := Read(context.Background(), "pve/data"); err != nil {
		t.Fatal(err)
	}
	write(time.Now().Add(-time.Minute))
	Read(context.Background(), "pve/data")
	if n := strings.Count(logs.String(), "thin pools are not known"); n != 2 {
		t.Fatalf("a lapse said %d times, want once before and once after a good reading:\n%s", n, logs.String())
	}
}

func TestEachKindOfHostHealthLapseIsSaidOnItsOwn(t *testing.T) {
	path, logger := hosthealth.Shared().Path, hosthealth.Shared().Logger
	t.Cleanup(func() { ReadFromHostHealth(false); hosthealth.Shared().Path, hosthealth.Shared().Logger = path, logger })
	ReadFromHostHealth(true)
	var logs bytes.Buffer
	hosthealth.Shared().Logger = func() *slog.Logger { return slog.New(slog.NewTextHandler(&logs, nil)) }
	hosthealth.Shared().Forget("lvs ")
	file := filepath.Join(t.TempDir(), "host-health.json")
	hosthealth.Shared().Path = file
	Read(context.Background(), "pve/data")
	stamp := time.Now()
	put := func(r hosthealth.Report) {
		t.Helper()
		body, _ := json.Marshal(r)
		if err := os.WriteFile(file, body, 0o644); err != nil {
			t.Fatal(err)
		}
		stamp = stamp.Add(time.Second)
		if err := os.Chtimes(file, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	put(hosthealth.Report{Format: hosthealth.Format + 1})
	Read(context.Background(), "pve/data")
	put(hosthealth.Report{Format: hosthealth.Format, LVS: &hosthealth.Reading{At: time.Now().UTC().Format(time.RFC3339Nano), Output: json.RawMessage(`{"report":7}`)}})
	if _, err := Read(context.Background(), "pve/data"); err == nil {
		t.Fatal("an lvs report that does not parse taken")
	}
	put(hosthealth.Report{Format: hosthealth.Format, LVS: &hosthealth.Reading{At: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano), Output: json.RawMessage(lvsReport)}})
	if _, err := Read(context.Background(), "pve/data"); err == nil || !strings.Contains(err.Error(), "the clock went back") {
		t.Fatalf("an lvs reading from after now: %v", err)
	}
	if n := strings.Count(logs.String(), "thin pools are not known"); n != 4 {
		t.Fatalf("%d lapses said, want 4 (missing, format, unparsable, from after now):\n%s", n, logs.String())
	}
}
