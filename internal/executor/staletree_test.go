package executor

import (
	"context"
	"log/slog"
	"testing"

	"kairo/internal/store"
)

type staleExits struct{ fakeExits }

func (f *staleExits) RecordTerminal(context.Context, string, string, int64, int, string) error {
	return store.ErrStaleEpoch
}

func TestAnAttemptWhoseExitIsStaleLetsGoOfItsProcessTree(t *testing.T) {
	e := NewLocal("e", &staleExits{}, t.TempDir(), slog.Default())
	e.mu.Lock()
	e.running["att_stale"] = 1
	e.trees = map[string]*treeHandle{"att_stale": {}}
	e.mu.Unlock()
	e.finishAttempt(AttemptRecord{AttemptID: "att_stale", ExecutorID: "e", LeaseID: "lease", Epoch: 1}, 0, nil)
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, held := e.trees["att_stale"]; held {
		t.Fatal("the process tree of an attempt the daemon no longer knows is kept")
	}
	if _, running := e.running["att_stale"]; running {
		t.Fatal("still running")
	}
}
