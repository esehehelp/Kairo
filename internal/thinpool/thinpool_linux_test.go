package thinpool

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/hosthealth"
)

func TestAnAgentThatIsNotRootReadsItsThinPoolsFromHostHealthWhileTheyAreFresh(t *testing.T) {
	previous, path := unprivileged, hosthealth.Shared().Path
	t.Cleanup(func() { unprivileged, hosthealth.Shared().Path = previous, path })
	unprivileged = func() bool { return true }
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
	if want, _ := Parse("pve/data", "66940387328 47.15 2.55"); err != nil || u != want {
		t.Fatalf("a fresh report: %+v %v", u, err)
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
