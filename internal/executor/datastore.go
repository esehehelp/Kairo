package executor

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"kairo/internal/config"
	"kairo/internal/machine"
	"kairo/internal/store"
)

const (
	storeRefreshInterval = 5 * time.Minute
	storeReportInterval  = 5 * time.Minute
	storeReportTimeout   = 30 * time.Minute
)

type servedStore struct {
	decl      machine.Store
	fs        storeFS
	usable    bool
	problem   string
	movedFrom string
}

func (e *storeWorker) fsForStores() storeFS { return localStoreFS{} }

func (e *storeWorker) serves(s machine.Store) bool {
	return s.Executor == "" || s.Executor == e.ID
}

func (e *storeWorker) refreshStores(ctx context.Context) {
	if !e.storesAt.IsZero() && time.Since(e.storesAt) < storeRefreshInterval {
		return
	}
	e.storesAt = time.Now()
	decls, err := e.Store.NodeStores(ctx, e.NodeID)
	if err != nil {
		if !e.storesWarned {
			e.Logger.Warn("cannot read this node's stores (a daemon older than stores answers 404); running without stores and scratch", "executor_id", e.ID, "error", err)
			e.storesWarned = true
		}
		return
	}
	e.storesWarned = false
	sort.Slice(decls, func(i, j int) bool { return decls[i].ID < decls[j].ID })
	fs := e.fsForStores()
	var served []servedStore
	for _, decl := range decls {
		if !e.serves(decl) {
			continue
		}
		s := servedStore{decl: decl.Normalized(), fs: fs, usable: true}
		if decl.MovedFrom != "" {
			moved, problem := e.moveStore(fs, s.decl)
			if !moved {
				s.usable, s.problem = false, problem
				e.Logger.Info("store being moved: not used meanwhile", "executor_id", e.ID, "store_id", decl.ID, "problem", problem)
				served = append(served, s)
				continue
			}
			s.movedFrom = decl.MovedFrom
		} else if _, local := fs.(localStoreFS); local {
			dropMoveMarker(decl.Root, decl.ID)
		}
		if err := fs.Ensure(ctx, decl.Root, decl.Filesystem, decl.Class != machine.StoreDurable); err != nil {
			s.usable, s.problem = false, err.Error()
			e.Logger.Warn("store not usable", "executor_id", e.ID, "store_id", decl.ID, "root", decl.Root, "error", err)
		}
		served = append(served, s)
	}
	refuseSharedPlaces(ctx, served)
	e.mu.Lock()
	e.stores = served
	e.storesKnown = true
	e.mu.Unlock()
	e.storeReportAt = time.Time{}
}

func refuseSharedPlaces(ctx context.Context, served []servedStore) {
	places := make([]string, len(served))
	for i, s := range served {
		places[i], _ = s.fs.Place(ctx, s.decl.Root)
	}
	for i := range served {
		s := &served[i]
		if !s.usable || s.decl.Class != machine.StoreVolatile {
			continue
		}
		for j, other := range served {
			if j != i && placesOverlap(places[i], places[j]) {
				s.usable = false
				s.problem = fmt.Sprintf("its root %s is, on disk, where store %s's root %s is, or inside or around it", s.decl.Root, other.decl.ID, other.decl.Root)
				break
			}
		}
	}
}

func (e *storeWorker) servedStores() []servedStore {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]servedStore(nil), e.stores...)
}

func (e *storeWorker) reportStores() {
	e.mu.Lock()
	due := !e.storeReporting && time.Since(e.storeReportAt) >= storeReportInterval && len(e.stores) != 0
	if due {
		e.storeReporting = true
		e.storeReportAt = time.Now()
	}
	stores := append([]servedStore(nil), e.stores...)
	e.mu.Unlock()
	if !due {
		return
	}
	go func() {
		defer func() {
			e.mu.Lock()
			e.storeReporting = false
			e.mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), storeReportTimeout)
		defer cancel()
		for _, s := range stores {
			obs := e.observeStore(ctx, s)
			remove, err := e.Store.ObserveStore(ctx, obs)
			if err != nil {
				e.Logger.Warn("store observation not recorded", "executor_id", e.ID, "store_id", s.decl.ID, "error", err)
				continue
			}
			e.removeLeftoverPacks(s, remove)
		}
	}()
}

func (e *storeWorker) observeStore(ctx context.Context, s servedStore) store.StoreObservation {
	obs := store.StoreObservation{StoreID: s.decl.ID, ExecutorID: e.ID, Root: s.decl.Root, Usable: s.usable, Problem: s.problem, MovedFrom: s.movedFrom}
	if !s.usable {
		return obs
	}
	obs.RootIdentity, _ = dirIdentity(s.decl.Root)
	e.scanStore(ctx, s, &obs)
	if s.decl.Containers && (e.Kind == config.KindWSLC || e.Kind == config.KindIncus) {
		obs.EngineBytes = engineBytes(engineBase(s.decl.Root))
	}
	if total, free, err := s.fs.Usage(ctx, s.decl.Root); err == nil {
		obs.TotalBytes, obs.FreeBytes = &total, &free
	} else {
		obs.Problem = "usage: " + err.Error()
	}
	return obs
}

func (e *storeWorker) scanStore(ctx context.Context, s servedStore, obs *store.StoreObservation) {
	started := time.Now()
	ids, unread, err := s.fs.List(ctx, s.decl.Root)
	if err != nil {
		if obs.Problem == "" {
			obs.Problem = "scratch: " + err.Error()
		}
		return
	}
	obs.Scratch = map[string]int64{}
	for _, id := range ids {
		if size, ok := e.scratchSize(ctx, s, id); ok {
			obs.Scratch[id] = size
		} else {
			obs.Scratch[id] = -1
		}
	}
	for _, id := range unread {
		obs.Scratch[id] = -1
	}
	obs.ScratchScanned = ctx.Err() == nil
	if runs, unread, err := s.fs.ListKind(ctx, s.decl.Root, kindOutput); err == nil {
		obs.Outputs = map[string]int64{}
		for _, id := range runs {
			if size, ok := e.outputSize(ctx, s, id); ok {
				obs.Outputs[id] = size
			} else {
				obs.Outputs[id] = -1
			}
		}
		for _, id := range unread {
			obs.Outputs[id] = -1
		}
		obs.OutputsScanned = ctx.Err() == nil
	} else if obs.Problem == "" {
		obs.Problem = "outputs: " + err.Error()
	}
	e.scanCaches(ctx, s, obs)
	scanPacks(s, obs)
	obs.ScanSeconds = time.Since(started).Seconds()
}

func packFileID(name string) (string, bool) {
	for _, suffix := range []string{packSuffix + manifestSuffix + partialSuffix, packSuffix + partialSuffix, packSuffix + manifestSuffix, packSuffix} {
		if id, ok := strings.CutSuffix(name, suffix); ok && validScratchID(id) {
			return id, true
		}
	}
	return "", false
}

func scanPacks(s servedStore, obs *store.StoreObservation) {
	if _, isLocal := s.fs.(localStoreFS); !isLocal {
		return
	}
	r, err := openDirPath(s.decl.Root, false)
	if err != nil {
		return
	}
	defer r.Close()
	dir, err := openPlainDir(r, packsDirName)
	if errors.Is(err, fs.ErrNotExist) {
		obs.Packs, obs.PacksScanned = map[string]int64{}, true
		return
	}
	if err != nil {
		return
	}
	defer dir.Close()
	f, err := dir.Open(".")
	if err != nil {
		return
	}
	entries, err := f.ReadDir(-1)
	f.Close()
	if err != nil {
		return
	}
	obs.Packs = map[string]int64{}
	for _, entry := range entries {
		id, ok := packFileID(entry.Name())
		if !ok || !entry.Type().IsRegular() {
			continue
		}
		if info, err := entry.Info(); err == nil {
			obs.Packs[id] += info.Size()
		}
	}
	obs.PacksScanned = true
}

func (e *storeWorker) removeLeftoverPacks(s servedStore, ids []string) {
	if _, isLocal := s.fs.(localStoreFS); !isLocal {
		return
	}
	for _, id := range ids {
		pack := id + packSuffix
		if err := removePackFiles(s.fs, s.decl.Root, id, pack, pack+manifestSuffix, pack+partialSuffix, pack+manifestSuffix+partialSuffix); err != nil {
			e.Logger.Warn("pack its object's records no longer need not removed", "store_id", s.decl.ID, "object_id", id, "error", err)
			continue
		}
		e.Logger.Info("pack its object's records no longer need removed", "store_id", s.decl.ID, "object_id", id)
	}
}

func (e *storeWorker) scratchSize(ctx context.Context, s servedStore, id string) (int64, bool) {
	running := e.attemptRunsHere(id)
	e.mu.Lock()
	size, measured := e.scratchSized[id]
	e.mu.Unlock()
	if measured && !running {
		return size, true
	}
	size, err := s.fs.Size(ctx, scratchPath(s.fs, s.decl.Root, id))
	if err != nil {
		return 0, false
	}
	if !running {
		e.mu.Lock()
		if e.scratchSized == nil {
			e.scratchSized = map[string]int64{}
		}
		e.scratchSized[id] = size
		e.mu.Unlock()
	}
	return size, true
}
