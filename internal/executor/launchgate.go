package executor

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"kairo/internal/config"
	"kairo/internal/machine"
)

const (
	launchBreakAfter = 3
	launchPauseFirst = time.Minute
	launchPauseMost  = 30 * time.Minute
)

func (e *Local) launchFailed(err error) {
	e.mu.Lock()
	e.launchFailures++
	failures := e.launchFailures
	var pause time.Duration
	if failures >= launchBreakAfter {
		e.launchPause = min(max(2*e.launchPause, launchPauseFirst), launchPauseMost)
		e.launchBreakUntil = time.Now().Add(e.launchPause)
		pause = e.launchPause
	}
	e.mu.Unlock()
	if pause > 0 {
		e.Logger.Warn("launches fail here before they start: nothing is reserved here for a while", "executor_id", e.ID, "failures", failures, "pause_seconds", pause.Seconds(), "error", err)
		e.engineCheckSoon()
	}
}

func (e *Local) launchBlocked() string {
	if err := e.checkLaunchLogSpace(); err != nil {
		return err.Error()
	}
	if why := e.storeWork().noUsableVolatile(); why != "" {
		return why
	}
	if e.Kind == config.KindWSLC {
		if self, err := os.Executable(); err == nil {
			if _, err := os.Stat(filepath.Join(filepath.Dir(self), wslcLinuxBinary)); err != nil {
				return "a wslc container's init, the Linux build of kairo beside the agent, is missing: " + err.Error()
			}
		}
	}
	e.mu.Lock()
	until, failures := e.launchBreakUntil, e.launchFailures
	e.mu.Unlock()
	if time.Now().Before(until) {
		return fmt.Sprintf("%d launches in a row failed before they started: nothing is reserved until %s", failures, until.Format(time.RFC3339))
	}
	return ""
}

func (e *Local) reservingBlocked() bool {
	why := e.launchBlocked()
	e.mu.Lock()
	changed := why != e.blockedWhy
	e.blockedWhy = why
	e.mu.Unlock()
	switch {
	case changed && why != "":
		e.Logger.Warn("nothing is reserved here: a launch could not start", "executor_id", e.ID, "reason", why)
	case changed:
		e.Logger.Info("reserving here again: what launches need is there", "executor_id", e.ID)
	}
	return why != ""
}

func (e *storeWorker) noUsableVolatile() string {
	if _, ok := e.backend().(ociBackend); !ok {
		return ""
	}
	declared := false
	for _, s := range e.servedStores() {
		if s.decl.Class != machine.StoreVolatile || s.movedFrom != "" {
			continue
		}
		declared = true
		if s.usable {
			return ""
		}
	}
	if declared {
		return "no volatile store here is usable"
	}
	return ""
}
