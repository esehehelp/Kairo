package executor

import (
	"context"
	"errors"

	"kairo/internal/store"
)

func (e *Local) makeOutput(launch *store.Launch) {
	if launch.RunID == "" {
		return
	}
	s, ok := e.storeWork().storeFor(launch)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), scratchCallTimeout)
	defer cancel()
	attemptID := launch.Attempt.ID
	dir, err := s.fs.CreateKind(ctx, s.decl.Root, kindOutput, launch.RunID)
	if err != nil {
		e.Logger.Warn("attempt starts without an output directory: not made", "attempt_id", attemptID, "run_id", launch.RunID, "store_id", s.decl.ID, "error", err)
		return
	}
	record := store.RunOutput{AttemptID: attemptID, LeaseID: launch.Lease.ID, Epoch: launch.Lease.CoordinationEpoch,
		RunID: launch.RunID, StoreID: s.decl.ID, ExecutorID: e.ID, Root: s.decl.Root, Path: dir}
	if err = e.retryUnanswered(ctx, func() error { return e.Store.RecordRunOutput(ctx, record) }); err != nil {
		e.Logger.Warn("attempt starts without an output directory: not recorded", "attempt_id", attemptID, "run_id", launch.RunID, "path", dir, "error", err)
		if errors.Is(err, store.ErrStaleEpoch) {
			_ = s.fs.RemoveKind(ctx, s.decl.Root, kindOutput, dir, launch.RunID, true)
		}
		return
	}
	e.mu.Lock()
	if e.outputs == nil {
		e.outputs = map[string]string{}
	}
	if e.outputRuns == nil {
		e.outputRuns = map[string]string{}
	}
	e.outputs[attemptID] = dir
	e.outputRuns[attemptID] = launch.RunID
	e.mu.Unlock()
	e.storeWork().forgetOutputSize(launch.RunID)
}

func (e *Local) outputEnv(launch *store.Launch) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	dir := e.outputs[launch.Attempt.ID]
	delete(e.outputs, launch.Attempt.ID)
	if dir == "" {
		return nil
	}
	return []string{"KAIRO_OUTPUT_DIR=" + dir}
}

func (e *storeWorker) outputSize(ctx context.Context, s servedStore, runID string) (int64, bool) {
	running := e.runRunsHere(runID)
	e.mu.Lock()
	size, measured := e.outputSized[runID]
	e.mu.Unlock()
	if measured && !running {
		return size, true
	}
	size, err := s.fs.Size(ctx, kindPath(s.fs, s.decl.Root, kindOutput, runID))
	if err != nil {
		return 0, false
	}
	if !running {
		e.mu.Lock()
		if e.outputSized == nil {
			e.outputSized = map[string]int64{}
		}
		e.outputSized[runID] = size
		e.mu.Unlock()
	}
	return size, true
}
