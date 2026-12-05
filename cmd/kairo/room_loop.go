package main

import (
	"context"
	"log/slog"
	"runtime/debug"
	"time"

	"kairo/internal/store"
)

const (
	roomEvery       = time.Second
	roomPassLimit   = 30 * time.Second
	roomErrorRepeat = time.Minute
)

type roomLoop struct {
	ensure    func(context.Context) ([]string, error)
	logger    *slog.Logger
	lastError string
	loggedAt  time.Time
}

func runRoomLoop(ctx context.Context, st *store.Store, logger *slog.Logger) {
	loop := &roomLoop{ensure: st.EnsureRoomAll, logger: logger}
	ticker := time.NewTicker(roomEvery)
	defer ticker.Stop()
	for {
		loop.pass(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (l *roomLoop) pass(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			l.failed(ctx, "panic", r, string(debug.Stack()))
		}
	}()
	passCtx, cancel := context.WithTimeout(ctx, roomPassLimit)
	defer cancel()
	asked, err := l.ensure(passCtx)
	if err != nil {
		l.failed(ctx, err.Error(), nil, "")
		return
	}
	if l.lastError != "" {
		l.logger.Info("room making works again", "after", l.lastError)
		l.lastError = ""
	}
	if len(asked) != 0 {
		l.logger.Info("asked for room: persistent attempts killed, the bench suspended", "asked", asked)
	}
}

func (l *roomLoop) failed(ctx context.Context, message string, panicked any, stack string) {
	if ctx.Err() != nil {
		return
	}
	if panicked != nil {
		l.lastError, l.loggedAt = "panic", time.Now()
		l.logger.Error("room making panicked", "panic", panicked, "stack", stack)
		return
	}
	if message == l.lastError && time.Since(l.loggedAt) < roomErrorRepeat {
		return
	}
	l.lastError, l.loggedAt = message, time.Now()
	l.logger.Error("room making failed", "error", message)
}
