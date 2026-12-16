package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestTheAgentMarksItselfAliveOnlyWhileItsTicksGoOn(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "agent.alive")
	last := time.Now()
	m := &aliveMarker{path: path, window: time.Second, lastTick: func() time.Time { return last }, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	holds := func() string {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if fields := strings.Fields(string(b)); len(fields) != 2 || fields[0] != strconv.Itoa(os.Getpid()) {
			t.Fatalf("alive file holds %q", b)
		}
		return string(b)
	}
	m.mark()
	holds()
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	m.mark()
	holds()
	if info, err := os.Stat(path); err != nil || !info.ModTime().After(old.Add(time.Minute)) {
		t.Fatalf("an alive file marked again keeps an old time: %v %v", info, err)
	}
	last = time.Now().Add(-2 * time.Second)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	m.mark()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("marked alive with its last tick 2 s ago, past a window of 1 s: %v", err)
	}
	last = time.Now()
	m.mark()
	holds()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("the alive file's directory holds %v %v: a write leaves only the alive file", entries, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	keepAlive(ctx, path, time.Hour, time.Second, func() time.Time { return time.Now() }, m.logger)
	holds()
}
