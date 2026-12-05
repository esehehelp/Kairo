package executor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"kairo/internal/config"
)

const (
	notStartedName      = "not-started"
	notStartedLimit     = 4 << 10
	engineProbeEvery    = 5 * time.Minute
	engineProbeFailing  = time.Minute
	engineProbeTimeout  = 2 * time.Minute
	engineRemakeEvery   = 10 * time.Minute
	engineRecordTimeout = 30 * time.Second
)

const (
	engineWedgedAfter  = 2
	engineRecoverEvery = 5 * time.Minute
)

var (
	engineMaintainEvery  = time.Second
	engineRestartTimeout = 5 * time.Minute
	engineRecordAgain    = 15 * time.Second
)

type engineHealth struct {
	at          time.Time
	soon        bool
	failing     string
	reported    *string
	recordTried time.Time
	remadeAt    time.Time
	recoveredAt time.Time
	failures    int
}

func notStartedPath(runDir string) string {
	return filepath.Join(filepath.Dir(runDir), notStartedName)
}

func writeNotStarted(runDir string, err error) {
	why := err.Error()
	if len(why) > notStartedLimit {
		why = why[:notStartedLimit]
	}
	_ = os.WriteFile(notStartedPath(runDir), []byte(why), 0o600)
}

func readNotStarted(containerDir string) (string, bool) {
	body, err := readRegular(filepath.Join(containerDir, notStartedName), notStartedLimit)
	if err != nil {
		return "", false
	}
	return strings.TrimSpace(string(body)), true
}

func (e *Local) engineCheckSoon() {
	e.mu.Lock()
	e.health.soon = true
	e.mu.Unlock()
}

func (e *Local) engineFails() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.health.failing != ""
}

func (e *Local) checkEngine(ctx context.Context) {
	if e.ObserveOnly {
		return
	}
	b, ok := e.backend().(ociBackend)
	if !ok || b.rt == nil {
		return
	}
	e.mu.Lock()
	h := &e.health
	interval := engineProbeEvery
	if h.failing != "" {
		interval = engineProbeFailing
	}
	due := h.soon || h.at.IsZero() || time.Since(h.at) >= interval
	if due {
		h.at, h.soon = time.Now(), false
	}
	e.mu.Unlock()
	if !due {
		return
	}
	pctx, cancel := context.WithTimeout(ctx, engineProbeTimeout)
	err := b.rt.probe(pctx)
	cancel()
	problem := ""
	if err != nil {
		problem = strings.Join(strings.Fields(err.Error()), " ")
	}
	e.mu.Lock()
	was := h.failing
	h.failing = problem
	reported := h.reported
	if problem == "" {
		h.failures = 0
	} else {
		h.failures++
	}
	failures := h.failures
	e.mu.Unlock()
	switch {
	case problem != "" && was == "":
		e.Logger.Warn("container engine fails: nothing is reserved here until it works again", "executor_id", e.ID, "error", problem)
	case problem == "" && was != "":
		e.Logger.Info("container engine works again", "executor_id", e.ID)
	}
	if reported == nil || *reported != problem {
		e.recordEngineHealth(ctx, problem)
	}
	if problem != "" && e.Kind == config.KindWSLC && (engineWedged(problem) || failures >= engineWedgedAfter) && time.Since(h.recoveredAt) >= engineRecoverEvery {
		if s, ok := e.storeWork().containersStore(); ok {
			e.engineMu.Lock()
			if e.engineIdle() {
				h.recoveredAt, h.remadeAt = time.Now(), time.Now()
				rctx, cancel := context.WithTimeout(ctx, engineRestartTimeout)
				why, err := e.wslcEngine().recover(rctx, engineBase(s.decl.Root))
				cancel()
				if err != nil {
					e.Logger.Warn("container engine: its session not moved off its held disks", "executor_id", e.ID, "detail", why, "error", err)
				} else {
					e.Logger.Info("container engine: its session moved to new disks, as it failed again with nothing running", "executor_id", e.ID, "detail", why)
				}
				e.engineCheckSoon()
			}
			e.engineMu.Unlock()
			return
		}
	}
	if problem != "" && e.Kind == config.KindWSLC && time.Since(h.remadeAt) >= engineRemakeEvery {
		e.engineMu.Lock()
		if e.engineIdle() {
			h.remadeAt = time.Now()
			rctx, cancel := context.WithTimeout(ctx, engineRestartTimeout)
			r, err := e.wslcEngine().restart(rctx, func(string) (string, error) { return "", nil }, "", "")
			cancel()
			if err != nil {
				e.Logger.Warn("container engine: its session not made again", "executor_id", e.ID, "error", err)
			} else {
				e.Logger.Info("container engine: its session made again, as it failed with nothing running", "executor_id", e.ID, "session", r.name)
			}
			e.engineCheckSoon()
		}
		e.engineMu.Unlock()
	}
}

func (e *Local) recordEngineHealth(ctx context.Context, problem string) {
	e.mu.Lock()
	e.health.recordTried = time.Now()
	e.mu.Unlock()
	rctx, cancel := context.WithTimeout(ctx, engineRecordTimeout)
	defer cancel()
	if err := e.Store.RecordEngineHealth(rctx, e.ID, problem); err != nil {
		e.Logger.Warn("container engine's health not recorded", "executor_id", e.ID, "error", err)
		return
	}
	e.mu.Lock()
	e.health.reported = &problem
	e.mu.Unlock()
}

func (e *Local) reportEngineAgain(ctx context.Context) {
	e.mu.Lock()
	h := &e.health
	due := h.reported != nil && *h.reported != h.failing || h.reported == nil && !h.at.IsZero()
	due = due && time.Since(h.recordTried) >= engineRecordAgain
	problem := h.failing
	e.mu.Unlock()
	if due {
		e.recordEngineHealth(ctx, problem)
	}
}

func (e *Local) maintainEngine(ctx context.Context) {
	tick := time.NewTicker(engineMaintainEvery)
	defer tick.Stop()
	for {
		e.checkEngine(ctx)
		e.reportEngineAgain(ctx)
		e.keepEngine(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
