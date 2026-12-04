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
	notStartedName     = "not-started"
	notStartedLimit    = 4 << 10
	engineProbeEvery   = 5 * time.Minute
	engineProbeFailing = time.Minute
	engineProbeTimeout = 2 * time.Minute
	engineRemakeEvery  = 10 * time.Minute
)

type engineHealth struct {
	at       time.Time
	soon     bool
	failing  string
	reported *string
	remadeAt time.Time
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
	e.mu.Unlock()
	switch {
	case problem != "" && was == "":
		e.Logger.Warn("container engine fails: nothing is reserved here until it works again", "executor_id", e.ID, "error", problem)
	case problem == "" && was != "":
		e.Logger.Info("container engine works again", "executor_id", e.ID)
	}
	if reported == nil || *reported != problem {
		if err := e.Store.RecordEngineHealth(ctx, e.ID, problem); err != nil {
			e.Logger.Warn("container engine's health not recorded", "executor_id", e.ID, "error", err)
		} else {
			e.mu.Lock()
			h.reported = &problem
			e.mu.Unlock()
		}
	}
	if problem != "" && e.Kind == config.KindWSLC && e.engineIdle() && time.Since(h.remadeAt) >= engineRemakeEvery {
		h.remadeAt = time.Now()
		r, err := e.wslcEngine().restart(ctx, func(string) (string, error) { return "", nil }, "")
		if err != nil {
			e.Logger.Warn("container engine: its session not made again", "executor_id", e.ID, "error", err)
		} else {
			e.Logger.Info("container engine: its session made again, as it failed with nothing running", "executor_id", e.ID, "session", r.name)
		}
		e.engineCheckSoon()
	}
}
