package executor

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
)

func TestReservingWaitsWhileWhatALaunchNeedsIsMissing(t *testing.T) {
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	e.FreeSpace = func(string) (int64, error) { return 1 << 40, nil }
	if why := e.launchBlocked(); why != "" {
		t.Fatalf("blocked with all there: %q", why)
	}
	e.Kind = "incus"
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: t.TempDir()}, fs: localStoreFS{}, usable: false}}
	if why := e.launchBlocked(); why != "no volatile store here is usable" {
		t.Fatalf("blocked for %q", why)
	}
	if !e.reservingBlocked() || !strings.Contains(logs.String(), "nothing is reserved here") {
		t.Fatalf("not told:\n%s", logs.String())
	}
	e.storeWork().stores[0].usable = true
	if e.reservingBlocked() || !strings.Contains(logs.String(), "reserving here again") {
		t.Fatalf("not told it reserves again:\n%s", logs.String())
	}
	e.Kind = "wslc"
	if why := e.launchBlocked(); !strings.Contains(why, "kairo beside the agent, is missing") {
		t.Fatalf("a wslc executor with no Linux build beside it blocked for %q", why)
	}
}

func TestLaunchesThatKeepFailingBeforeTheyStartPauseReserving(t *testing.T) {
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	e.FreeSpace = func(string) (int64, error) { return 1 << 40, nil }
	failed := errors.New("ensureSource: no space")
	for i := 0; i < 5; i++ {
		e.launchFailed("task:one", failed)
	}
	if why := e.launchBlocked(); why != "" {
		t.Fatalf("paused for one task failing again and again: %q", why)
	}
	e.launchFailed("task:two", failed)
	if why := e.launchBlocked(); why != "" {
		t.Fatalf("paused after two tasks failed: %q", why)
	}
	e.launchFailed("task:three", failed)
	if why := e.launchBlocked(); !strings.Contains(why, "launches of 3 different tasks in a row failed") {
		t.Fatalf("not paused: %q", why)
	}
	if e.launchPause != launchPauseFirst {
		t.Fatalf("pause %s", e.launchPause)
	}
	e.launchBreakUntil = time.Now().Add(-time.Second)
	e.launchFailed("task:four", failed)
	if e.launchPause != 2*launchPauseFirst {
		t.Fatalf("pause not doubled: %s", e.launchPause)
	}
	e.mu.Lock()
	e.launchFailures, e.launchPause, e.launchBreakUntil, e.launchFailedBy = 0, 0, time.Time{}, nil
	e.mu.Unlock()
	if why := e.launchBlocked(); why != "" {
		t.Fatalf("blocked after a launch went through: %q", why)
	}
}
