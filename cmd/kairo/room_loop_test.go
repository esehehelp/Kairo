package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestTheRoomLoopLogsARepeatedFailureOnceAndSurvivesAPanic(t *testing.T) {
	var logs bytes.Buffer
	var calls int
	var deadline time.Time
	answer := func(ctx context.Context) ([]string, error) {
		calls++
		deadline, _ = ctx.Deadline()
		switch calls {
		case 1, 2:
			return nil, errors.New("lock timeout")
		case 3:
			panic("planner bug")
		}
		return []string{"att_victim"}, nil
	}
	loop := &roomLoop{ensure: answer, logger: slog.New(slog.NewTextHandler(&logs, nil))}
	for range 4 {
		loop.pass(context.Background())
	}
	out := logs.String()
	if n := strings.Count(out, "room making failed"); n != 1 {
		t.Fatalf("a repeated failure logged %d times:\n%s", n, out)
	}
	if !strings.Contains(out, "room making panicked") || !strings.Contains(out, "planner bug") {
		t.Fatalf("the panic not logged:\n%s", out)
	}
	if !strings.Contains(out, "room making works again") || !strings.Contains(out, "att_victim") {
		t.Fatalf("the pass after the panic not logged:\n%s", out)
	}
	if deadline.IsZero() || time.Until(deadline) > roomPassLimit {
		t.Fatalf("a pass without its deadline: %v", deadline)
	}
}
