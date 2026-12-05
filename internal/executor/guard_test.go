package executor

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAGoroutineThatPanicsIsToldAndStartedAgainUntilItPanicsTooOften(t *testing.T) {
	var logs syncBuffer
	health := &fakeHealth{}
	e := NewLocal("e", health, t.TempDir(), slog.New(slog.NewTextHandler(&logs, nil)))
	e.Interval = time.Millisecond
	var exited atomic.Int32
	old := panicExit
	panicExit = func(code int) { exited.Store(int32(code)) }
	t.Cleanup(func() { panicExit = old })
	ctx := context.Background()
	var runs atomic.Int32
	e.guarded(ctx, "observe:gpu", func(context.Context) {
		if runs.Add(1) <= 2 {
			panic("index out of range [3] with length 3")
		}
	})
	if runs.Load() != 3 || exited.Load() != 0 {
		t.Fatalf("ran %d times, exited %d", runs.Load(), exited.Load())
	}
	out := logs.String()
	if !strings.Contains(out, "goroutine panicked") || !strings.Contains(out, "goroutine=observe:gpu") || !strings.Contains(out, "stack=") {
		t.Fatalf("logs:\n%s", out)
	}
	health.mu.Lock()
	recorded := append([]string(nil), health.recorded...)
	health.mu.Unlock()
	if len(recorded) != 2 || !strings.Contains(recorded[0], "observe:gpu panicked: index out of range") {
		t.Fatalf("engine health recorded %v", recorded)
	}
	e.runGuarded(ctx, "observe:gpu", func(context.Context) { panic("again") })
	if exited.Load() != panicExitTo || !strings.Contains(logs.String(), "the agent ends") {
		t.Fatalf("not ended after a third panic in 10 min: %d", exited.Load())
	}
	e.panics.mu.Lock()
	e.panics.at["tick"] = []time.Time{time.Now().Add(-time.Hour), time.Now().Add(-time.Hour)}
	e.panics.mu.Unlock()
	exited.Store(0)
	e.runGuarded(ctx, "tick", func(context.Context) { panic("once") })
	if exited.Load() != 0 {
		t.Fatal("ended for panics older than 10 min")
	}
}

func TestAGoroutineThatPanicsHoldingALockEndsTheAgent(t *testing.T) {
	var logs syncBuffer
	e := NewLocal("e", &fakeHealth{}, t.TempDir(), slog.New(slog.NewTextHandler(&logs, nil)))
	e.Interval = time.Millisecond
	var exited atomic.Int32
	oldExit, oldWait := panicExit, panicLockWait
	panicExit, panicLockWait = func(code int) { exited.Store(int32(code)) }, 50*time.Millisecond
	t.Cleanup(func() { panicExit, panicLockWait = oldExit, oldWait })
	ctx := context.Background()
	e.runGuarded(ctx, "tick", func(context.Context) {
		e.cacheMu.Lock()
		panic("nil map")
	})
	if exited.Load() != panicExitTo || !strings.Contains(logs.String(), "panicked holding a lock") || !strings.Contains(logs.String(), "lock=cacheMu") {
		t.Fatalf("exited %d\n%s", exited.Load(), logs.String())
	}
	e.cacheMu.Unlock()
	exited.Store(0)
	var runs atomic.Int32
	e.guarded(ctx, "tick", func(context.Context) {
		if runs.Add(1) == 1 {
			e.mu.Lock()
			defer e.mu.Unlock()
			panic("deferred unlock")
		}
	})
	if exited.Load() != 0 || runs.Load() != 2 {
		t.Fatalf("a panic that let go of its lock: exited %d, ran %d", exited.Load(), runs.Load())
	}
}
