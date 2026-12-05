package executor

import (
	"context"
	"time"

	"kairo/internal/store"
)

const leftBehindReportInterval = time.Minute

var (
	leftoverGrace     = 10 * time.Second
	leftoverKillAfter = 30 * time.Second
	leftoverKillAgain = 10 * time.Second
)

type leftover struct {
	seen, asked, killedAt time.Time
	killed                bool
}

func (e *Local) leftBehind(ctx context.Context, attempt store.Attempt) (bool, error) {
	left, err := e.treeAlive(ctx, e.exitedTree(attempt))
	if err == nil && !left {
		e.mu.Lock()
		delete(e.leftReported, attempt.ID)
		delete(e.exitedLeftovers, attempt.ID)
		e.mu.Unlock()
	}
	return left, err
}

func (e *Local) exitedTree(attempt store.Attempt) processTree {
	t := processTree{attemptID: attempt.ID}
	e.mu.Lock()
	t.handle = e.trees[attempt.ID]
	e.mu.Unlock()
	if attempt.PID != nil {
		t.group = *attempt.PID
	}
	if attempt.ProcessIdentity != nil {
		t.identity = *attempt.ProcessIdentity
	}
	return t
}

func (e *Local) endLeftBehind(ctx context.Context, attempt store.Attempt) {
	now := time.Now()
	e.mu.Lock()
	if e.exitedLeftovers == nil {
		e.exitedLeftovers = map[string]leftover{}
	}
	l, known := e.exitedLeftovers[attempt.ID]
	if !known {
		e.exitedLeftovers[attempt.ID] = leftover{seen: now}
	}
	e.mu.Unlock()
	if !known {
		return
	}
	t := e.exitedTree(attempt)
	switch {
	case l.asked.IsZero() && now.Sub(l.seen) >= leftoverGrace:
		err := e.stopTreeGracefully(ctx, t)
		e.Logger.Info("asking what the exited attempt left running to stop", "attempt_id", attempt.ID, "error", err)
		l.asked = now
	case !l.asked.IsZero() && now.Sub(l.asked) >= leftoverKillAfter && (!l.killed || now.Sub(l.killedAt) >= leftoverKillAgain):
		err := e.killTree(ctx, t)
		if !l.killed {
			e.Logger.Warn("killed what the exited attempt left running", "attempt_id", attempt.ID, "error", err)
		}
		l.killed, l.killedAt = true, now
	default:
		return
	}
	e.mu.Lock()
	e.exitedLeftovers[attempt.ID] = l
	e.mu.Unlock()
}

func (e *Local) warnLeftBehind(attemptID string, err error) {
	e.mu.Lock()
	if e.leftReported == nil {
		e.leftReported = map[string]time.Time{}
	}
	last, seen := e.leftReported[attemptID]
	due := !seen || time.Since(last) >= leftBehindReportInterval
	if due {
		e.leftReported[attemptID] = time.Now()
	}
	e.mu.Unlock()
	if !due {
		return
	}
	if err != nil {
		e.Logger.Warn("liveness of what the attempt left is unknown; retaining lease", "attempt_id", attemptID, "error", err)
		return
	}
	e.Logger.Warn("the attempt's registered processes exited but processes it started still run; retaining lease", "attempt_id", attemptID)
}
