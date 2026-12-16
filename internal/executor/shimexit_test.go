package executor

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTheShimTriesItsExitAgainUntilItIsWritten(t *testing.T) {
	defer func(was time.Duration) { exitWriteFor = was }(exitWriteFor)
	exitWriteFor = 10 * time.Second
	dir := filepath.Join(t.TempDir(), "not-yet")
	path := filepath.Join(dir, "att.exit")
	go func() {
		time.Sleep(300 * time.Millisecond)
		_ = os.MkdirAll(dir, 0o755)
	}()
	if code := writeShimExit(path, 3); code != 3 {
		t.Fatalf("code %d", code)
	}
	body, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(body), `"exit_code":3`) {
		t.Fatalf("exit %q %v", body, err)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("temporary file left: %v", err)
	}
	exitWriteFor = 200 * time.Millisecond
	started := time.Now()
	if code := writeShimExit(filepath.Join(t.TempDir(), "never", "att.exit"), 4); code != 4 || time.Since(started) > 5*time.Second {
		t.Fatalf("an exit that cannot be written: code %d after %s", code, time.Since(started))
	}
}

func TestARecordOfAnExecutorDisabledHereIsWarnedOfAndOneRemovedIsToBeStopped(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(recordsDir(dir), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, r := range []AttemptRecord{{AttemptID: "att_off", ExecutorID: "off", PID: 1}, {AttemptID: "att_gone", ExecutorID: "removed", PID: 1}} {
		if err := writeRecord(dir, r); err != nil {
			t.Fatal(err)
		}
	}
	var logs bytes.Buffer
	out, lost, removed := AdoptableAndLost(dir, map[string]bool{"off": false}, slog.New(slog.NewTextHandler(&logs, nil)))
	if len(out) != 0 || len(lost) != 0 || len(removed) != 1 || removed[0].AttemptID != "att_gone" {
		t.Fatalf("adopted %+v, lost %+v, removed %+v", out, lost, removed)
	}
	if !strings.Contains(logs.String(), "an executor disabled in this agent's config") {
		t.Fatalf("not warned:\n%s", logs.String())
	}
	for _, id := range []string{"att_off", "att_gone"} {
		if _, err := os.Stat(recordPath(dir, id)); err != nil {
			t.Fatalf("record %s removed: %v", id, err)
		}
	}
}
