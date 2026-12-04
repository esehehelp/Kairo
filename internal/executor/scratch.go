package executor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
)

const (
	scratchSettleInterval = 10 * time.Second
	scratchCallTimeout    = 2 * time.Minute
	scratchSettleTimeout  = time.Hour
)

func (e *storeWorker) storeFor(launch *store.Launch) (servedStore, bool) {
	if launch.Store == "" {
		return e.scratchStore()
	}
	for _, s := range e.servedStores() {
		if s.decl.ID == launch.Store && s.usable && s.decl.Class == machine.StoreVolatile {
			return s, true
		}
	}
	return servedStore{}, false
}

func (e *storeWorker) checkStore(launch *store.Launch) error {
	if launch.Store == "" {
		return nil
	}
	if _, ok := e.storeFor(launch); !ok {
		return fmt.Errorf("store %s is not a usable volatile store executor %s serves", launch.Store, e.ID)
	}
	return nil
}

func (e *storeWorker) scratchStore() (servedStore, bool) {
	for _, s := range e.servedStores() {
		if s.usable && s.decl.Class == machine.StoreVolatile {
			return s, true
		}
	}
	return servedStore{}, false
}

func (e *Local) makeScratch(launch *store.Launch) {
	s, ok := e.storeWork().storeFor(launch)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), scratchCallTimeout)
	defer cancel()
	attemptID := launch.Attempt.ID
	dir, err := s.fs.Create(ctx, s.decl.Root, attemptID)
	if err != nil {
		e.Logger.Warn("attempt starts without scratch: not made", "attempt_id", attemptID, "store_id", s.decl.ID, "error", err)
		return
	}
	record := store.AttemptScratch{AttemptID: attemptID, LeaseID: launch.Lease.ID, Epoch: launch.Lease.CoordinationEpoch,
		StoreID: s.decl.ID, ExecutorID: e.ID, Root: s.decl.Root, Path: dir}
	if err = e.retryUnanswered(ctx, func() error { return e.Store.RecordAttemptScratch(ctx, record) }); err != nil {
		e.Logger.Warn("attempt starts without scratch: not recorded", "attempt_id", attemptID, "store_id", s.decl.ID, "error", err)
		if removeErr := s.fs.Remove(ctx, s.decl.Root, dir, attemptID, true); removeErr != nil {
			e.Logger.Warn("unrecorded scratch not removed", "attempt_id", attemptID, "path", dir, "error", removeErr)
		}
		return
	}
	e.mu.Lock()
	if e.scratch == nil {
		e.scratch = map[string]string{}
	}
	e.scratch[attemptID] = dir
	e.mu.Unlock()
}

func (e *Local) scratchDir(attemptID string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.scratch[attemptID]
}

func (e *Local) forgetScratch(attemptID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.scratch, attemptID)
}

func (e *Local) scratchEnv(launch *store.Launch) []string {
	dir := e.scratchDir(launch.Attempt.ID)
	if dir == "" {
		return nil
	}
	env := []string{"KAIRO_SCRATCH=" + dir}
	if launch.ScratchTmpdir {
		for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
			env = append(env, name+"="+dir)
		}
	}
	return env
}

func (e *storeWorker) settleScratch() {
	e.mu.Lock()
	due := e.storesKnown && !e.scratchSettling && time.Since(e.scratchSettleAt) >= scratchSettleInterval
	if due {
		e.scratchSettling = true
		e.scratchSettleAt = time.Now()
	}
	e.mu.Unlock()
	if !due {
		return
	}
	go func() {
		defer func() {
			e.mu.Lock()
			e.scratchSettling = false
			e.mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), scratchSettleTimeout)
		defer cancel()
		e.settleDueScratch(ctx)
	}()
}

func (e *storeWorker) settleDueScratch(ctx context.Context) {
	due, err := e.Store.ScratchToSettle(ctx, e.ID)
	if err != nil {
		e.scratchProblem("", "scratch to settle not read", err)
		return
	}
	e.scratchProblem("", "", nil)
	fs := e.fsForStores()
	for _, k := range due {
		var err error
		if k.Action == store.ScratchDelete {
			err = e.Store.SettleScratch(ctx, store.ScratchSettled{AttemptID: k.AttemptID, State: store.ScratchDeleting})
		}
		var settled store.ScratchSettled
		if err == nil {
			settled, err = settleOnDisk(ctx, fs, k)
		}
		if err == nil {
			err = e.Store.SettleScratch(ctx, settled)
		}
		if err != nil {
			e.scratchProblem(k.AttemptID, "scratch not settled", err)
			continue
		}
		e.scratchProblem(k.AttemptID, "", nil)
		if settled.State == "kept" && settled.Bytes != nil {
			e.mu.Lock()
			if e.scratchSized == nil {
				e.scratchSized = map[string]int64{}
			}
			e.scratchSized[k.AttemptID] = *settled.Bytes
			e.mu.Unlock()
		}
		e.Logger.Info("scratch "+settled.State, "attempt_id", k.AttemptID, "path", k.Path, "reason", k.Reason)
	}
}

func settleOnDisk(ctx context.Context, fs storeFS, k store.ScratchSettlement) (store.ScratchSettled, error) {
	settled := store.ScratchSettled{AttemptID: k.AttemptID}
	keep := func(reason string) (store.ScratchSettled, error) {
		settled.State, settled.Reason = "kept", reason
		if size, err := fs.Size(ctx, k.Path); err == nil {
			settled.Bytes = &size
		}
		return settled, nil
	}
	switch k.Action {
	case store.ScratchLeave:
		settled.State = "kept"
		return settled, nil
	case store.ScratchKeep:
		return keep("")
	case store.ScratchDelete:
	default:
		return settled, fmt.Errorf("unknown scratch action %q", k.Action)
	}
	err := fs.Remove(ctx, k.Root, k.Path, k.AttemptID, false)
	switch {
	case err == nil:
		settled.State = "deleted"
		return settled, nil
	case errors.Is(err, errOutsideRoot), errors.Is(err, errScratchLink), errors.Is(err, errScratchMarker):
		return keep(k.Reason + "; not deleted: " + err.Error())
	}
	return settled, err
}

func (e *storeWorker) scratchProblem(attemptID, message string, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if message == "" {
		delete(e.scratchProblems, attemptID)
		return
	}
	text := message + ": " + err.Error()
	if e.scratchProblems[attemptID] == text {
		return
	}
	if e.scratchProblems == nil {
		e.scratchProblems = map[string]string{}
	}
	e.scratchProblems[attemptID] = text
	e.Logger.Warn(message, "executor_id", e.ID, "attempt_id", attemptID, "error", err)
}
