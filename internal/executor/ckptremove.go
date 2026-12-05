package executor

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"path/filepath"
	"strings"

	"kairo/internal/store"
)

func (e *storeWorker) removeCheckpoints(ctx context.Context) {
	orders, err := e.Store.CheckpointRemovalsToMake(ctx, e.ID)
	if err != nil {
		e.roundProblem(&e.deletions, "", "checkpoint removals to make not read", err)
		return
	}
	served := map[string]servedStore{}
	for _, s := range e.servedStores() {
		served[s.decl.ID] = s
	}
	for _, r := range orders {
		key := "checkpoint:" + r.CommandID + "/" + r.RunID + "/" + r.StoreID
		s, ok := served[r.StoreID]
		if !ok || !s.usable || s.decl.Root != r.Root || !e.due(&e.deletions, key) {
			continue
		}
		if _, isLocal := s.fs.(localStoreFS); !isLocal {
			continue
		}
		settle := func(state string, bytes int64, reason string) error {
			return e.Store.SettleCheckpointRemoval(ctx, store.RemovalSettled{CommandID: r.CommandID, RunID: r.RunID, StoreID: r.StoreID, ExecutorID: e.ID,
				State: state, Bytes: bytes, Reason: reason})
		}
		if err := settle(store.RemovalRemoving, 0, ""); err != nil {
			if errors.Is(err, store.ErrRemovalRefused) {
				e.roundProblem(&e.deletions, key, "", nil)
				e.Logger.Info("dropped checkpoint left in place", "command_id", r.CommandID, "run_id", r.RunID, "file", r.File, "reason", err)
				continue
			}
			e.roundProblem(&e.deletions, key, "checkpoint removal not claimed", err)
			continue
		}
		bytes, err := removeRunFile(ctx, s.decl.Root, r.RunID, r.File)
		state, reason := store.RemovalRemoved, ""
		switch {
		case err == nil:
		case errors.Is(err, errOutsideRoot), errors.Is(err, errScratchLink), errors.Is(err, errScratchMarker):
			state, reason, bytes = store.RemovalKept, "not removed: "+err.Error(), 0
		default:
			e.roundProblem(&e.deletions, key, "dropped checkpoint not removed", err)
			continue
		}
		if err := settle(state, bytes, reason); err != nil {
			e.roundProblem(&e.deletions, key, "checkpoint removal not recorded", err)
			continue
		}
		e.roundProblem(&e.deletions, key, "", nil)
		if state == store.RemovalKept {
			e.Logger.Warn("dropped checkpoint kept: not removed for safety", "command_id", r.CommandID, "run_id", r.RunID, "file", r.File, "reason", reason)
			continue
		}
		e.Logger.Info("dropped checkpoint removed from its run's output", "command_id", r.CommandID, "run_id", r.RunID, "file", r.File, "bytes", bytes)
	}
}

func runFileNames(file string) ([]string, bool) {
	if file == "" || strings.ContainsAny(file, "\\\x00") || path.IsAbs(file) || path.Clean(file) != file {
		return nil, false
	}
	names := strings.Split(file, "/")
	for _, name := range names {
		if name == "" || name == "." || name == ".." || !filepath.IsLocal(name) {
			return nil, false
		}
	}
	if len(names) == 1 && names[0] == kindOutput.marker {
		return nil, false
	}
	return names, true
}

func removeRunFile(ctx context.Context, root, runID, file string) (int64, error) {
	names, ok := runFileNames(file)
	if !validScratchID(runID) || !ok {
		return 0, fmt.Errorf("%w: run %q, file %q", errOutsideRoot, runID, file)
	}
	root = filepath.Clean(root)
	r, err := openDirPath(root, false)
	if err != nil {
		return 0, err
	}
	defer r.Close()
	kr, err := openPlainDir(r, kindOutput.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer kr.Close()
	runDir := filepath.Join(root, kindOutput.dir, runID)
	rr, err := openPlainDir(kr, runID)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer rr.Close()
	if named, err := readKindMarker(kr, kindOutput, runID); err != nil || named != runID {
		return 0, fmt.Errorf("%w: %s (%v)", errScratchMarker, runDir, err)
	}
	dir := rr
	for _, name := range names[:len(names)-1] {
		next, err := openPlainDir(dir, name)
		if dir != rr {
			dir.Close()
		}
		if errors.Is(err, fs.ErrNotExist) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		dir = next
	}
	if dir != rr {
		defer dir.Close()
	}
	last := names[len(names)-1]
	target := filepath.Join(runDir, filepath.FromSlash(file))
	fi, err := dir.Lstat(last)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var size int64
	switch {
	case isLink(fi):
	case fi.IsDir():
		mounts, err := mountsUnderFn(target)
		if err != nil {
			return 0, err
		}
		if len(mounts) > 0 {
			return 0, fmt.Errorf("%w: %s is or holds a mount point (%s)", errScratchLink, target, mounts[0])
		}
		sub, err := openPlainDir(dir, last)
		if err != nil {
			return 0, err
		}
		size, err = treeSize(ctx, sub, target, nil)
		sub.Close()
		if err != nil {
			return 0, err
		}
	default:
		size = fi.Size()
	}
	if err := dir.RemoveAll(last); err != nil {
		if !makeDirsWritable(ctx, dir, last) {
			return 0, err
		}
		if err = dir.RemoveAll(last); err != nil {
			return 0, err
		}
	}
	return size, nil
}
