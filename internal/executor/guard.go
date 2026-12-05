package executor

import (
	"context"
	"fmt"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

const (
	panicWindow  = 10 * time.Minute
	panicsMost   = 3
	panicExitTo  = 70
	panicTextMax = 512
)

var panicExit = func(code int) { os.Exit(code) }

type panicLog struct {
	mu sync.Mutex
	at map[string][]time.Time
}

func (l *panicLog) add(name string, now time.Time) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.at == nil {
		l.at = map[string][]time.Time{}
	}
	kept := l.at[name][:0]
	for _, t := range l.at[name] {
		if now.Sub(t) < panicWindow {
			kept = append(kept, t)
		}
	}
	l.at[name] = append(kept, now)
	return len(l.at[name])
}

func (e *Local) guarded(ctx context.Context, name string, fn func(context.Context)) {
	for ctx.Err() == nil {
		if e.runGuarded(ctx, name, fn) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(e.tickInterval()):
		}
	}
}

func (e *Local) tickInterval() time.Duration {
	if e.Interval > 0 {
		return e.Interval
	}
	return 250 * time.Millisecond
}

func (e *Local) runGuarded(ctx context.Context, name string, fn func(context.Context)) (returned bool) {
	defer func() {
		if r := recover(); r != nil {
			e.panicked(ctx, name, r, debug.Stack())
			returned = false
		}
	}()
	fn(ctx)
	return true
}

func (e *Local) panicked(ctx context.Context, name string, r any, stack []byte) {
	what := strings.Join(strings.Fields(fmt.Sprint(r)), " ")
	if len(what) > panicTextMax {
		what = what[:panicTextMax]
	}
	n := e.panics.add(name, time.Now())
	e.Logger.Error("goroutine panicked", "executor_id", e.ID, "goroutine", name, "panic", what, "times_in_10_min", n, "stack", string(stack))
	e.recordEngineHealth(ctx, fmt.Sprintf("%s panicked: %s", name, what))
	if n >= panicsMost {
		e.Logger.Error("goroutine panicked 3 times in 10 min: the agent ends to be started again", "executor_id", e.ID, "goroutine", name)
		panicExit(panicExitTo)
	}
}
