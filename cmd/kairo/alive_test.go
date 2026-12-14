package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTheAgentMarksItselfAliveOnlyWhileItsTicksGoOn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.alive")
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		keepAlive(ctx, path, 10*time.Millisecond, time.Second, func() time.Time { return time.Unix(0, last.Load()) }, slog.New(slog.NewTextHandler(io.Discard, nil)))
		close(done)
	}()
	written := func() bool {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if b, err := os.ReadFile(path); err == nil && len(b) > 0 {
				return true
			}
			time.Sleep(5 * time.Millisecond)
		}
		return false
	}
	if !written() {
		t.Fatal("not marked alive while ticking")
	}
	b, _ := os.ReadFile(path)
	if fields := strings.Fields(string(b)); len(fields) != 2 || fields[0] != strconv.Itoa(os.Getpid()) {
		t.Fatalf("alive file holds %q", b)
	}
	last.Store(time.Now().Add(-2 * time.Second).UnixNano())
	time.Sleep(300 * time.Millisecond)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("marked alive with its last tick 2 s ago, past a window of 1 s: %v", err)
	}
	last.Store(time.Now().UnixNano())
	if !written() {
		t.Fatal("not marked alive again once ticking again")
	}
	cancel()
	<-done
}
