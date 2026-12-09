package executor

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
)

const (
	evictInterval     = time.Minute
	evictRoundTimeout = 6 * time.Hour
)

var errEvictInUse = errors.New("an attempt still runs in it")

func (e *storeWorker) makeEvictions() {
	e.startRound(&e.evictions, evictInterval, evictRoundTimeout, e.evictDue)
}

const evictAsksPerRound = 8

func (e *storeWorker) evictDue(ctx context.Context) {
	kept := map[string]bool{}
	for range evictAsksPerRound {
		if e.evictOrdered(ctx, kept) == 0 || ctx.Err() != nil {
			return
		}
	}
}

func (e *storeWorker) evictOrdered(ctx context.Context, keptBefore map[string]bool) (kept int) {
	orders, err := e.Store.EvictionsToMake(ctx, e.ID, e.rawWanted())
	if err != nil {
		e.roundProblem(&e.evictions, "", "evictions to make not read", err)
		return 0
	}
	e.roundProblem(&e.evictions, "", "", nil)
	served := map[string]servedStore{}
	for _, s := range e.servedStores() {
		served[s.decl.ID] = s
	}
	for _, o := range orders {
		s, ok := served[o.StoreID]
		if !ok || !s.usable || s.decl.Class != machine.StoreVolatile || s.decl.Root != o.Root || keptBefore[o.Kind+":"+o.ObjectID] || !e.due(&e.evictions, o.ObjectID) {
			continue
		}
		if _, isLocal := s.fs.(localStoreFS); !isLocal {
			continue
		}
		switch o.Kind {
		case store.EvictPlacement:
			err = removeBrought(s.decl.Root, o.ObjectID)
		case store.EvictTemporal:
			err = e.evictTemporal(ctx, s, o)
		case store.EvictRaw:
			err = removeRaw(s.decl.Root, o.ObjectID)
		case store.EvictCache:
			err = e.evictCache(ctx, s, o)
		default:
			continue
		}
		settled := store.EvictionSettled{ObjectID: o.ObjectID, Kind: o.Kind, StoreID: o.StoreID, ExecutorID: e.ID, Evicted: true}
		switch {
		case err == nil:
			err = e.Store.SettleEviction(ctx, settled)
		case errors.Is(err, errOutsideRoot), errors.Is(err, errScratchLink), errors.Is(err, errScratchMarker), errors.Is(err, errSourceChanged), errors.Is(err, errEvictInUse):
			settled.Evicted, settled.Reason = false, "not evicted: "+err.Error()
			err = e.Store.SettleEviction(ctx, settled)
		}
		if err != nil {
			e.roundProblem(&e.evictions, o.ObjectID, "not evicted", err)
			continue
		}
		e.roundProblem(&e.evictions, o.ObjectID, "", nil)
		if !settled.Evicted {
			kept++
			keptBefore[o.Kind+":"+o.ObjectID] = true
			e.Logger.Warn("kept instead of evicted", "object_id", o.ObjectID, "kind", o.Kind, "store_id", o.StoreID, "reason", settled.Reason)
			continue
		}
		e.Logger.Info("evicted for room", "object_id", o.ObjectID, "kind", o.Kind, "store_id", o.StoreID, "bytes", o.Bytes)
	}
	return kept
}

func (e *storeWorker) evictTemporal(ctx context.Context, s servedStore, o store.EvictionOrder) error {
	root := s.decl.Root
	if o.ObjectKind == store.ObjectImport {
		err := checkPackedDir(ctx, root, o.Path, o.ObjectID)
		if err == nil {
			err = onSameFilesystem(o.Path, root)
		}
		if err == nil {
			err = removeImportedDir(o.Path)
		}
		if err == nil {
			err = removePack(s.fs, root, o.ObjectID)
		}
		return err
	}
	kind, known := kindOf(o.ObjectKind)
	if !known || kind.dir != kindOutput.dir {
		return fmt.Errorf("%w: a temporal object of kind %q", errOutsideRoot, o.ObjectKind)
	}
	if e.inUse(kind, o.SourceID) {
		return errEvictInUse
	}
	err := checkPacked(ctx, root, kind, o.SourceID, o.ObjectID)
	if err == nil {
		err = s.fs.RemoveKind(ctx, root, kind, kindPath(s.fs, root, kind, o.SourceID), o.SourceID, false)
	}
	if err == nil {
		err = removePack(s.fs, root, o.ObjectID)
	}
	return err
}

func removeBrought(root, objectID string) error {
	if !validScratchID(objectID) {
		return fmt.Errorf("%w: object %q", errOutsideRoot, objectID)
	}
	r, err := openDirPath(filepath.Clean(root), false)
	if err != nil {
		return err
	}
	defer r.Close()
	dir, err := openPlainDir(r, inputsDirName)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	aside := objectID + deletingSuffix
	if err := removeAside(context.Background(), dir, aside); err != nil {
		return err
	}
	fi, err := dir.Lstat(objectID)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if isLink(fi) || !fi.IsDir() {
		return fmt.Errorf("%w: %s", errScratchLink, filepath.Join(root, inputsDirName, objectID))
	}
	if err := renameSettled(context.Background(), dir, objectID, aside, nil); err != nil {
		return err
	}
	return removeAside(context.Background(), dir, aside)
}
