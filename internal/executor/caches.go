package executor

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"kairo/internal/store"
)

const cacheMeasureEvery = 30 * time.Minute

type cacheSize struct {
	bytes int64
	at    time.Time
}

func (e *storeWorker) scanCaches(ctx context.Context, s servedStore, obs *store.StoreObservation) {
	projects, unread, err := s.fs.ListKind(ctx, s.decl.Root, kindCache)
	if err != nil {
		return
	}
	obs.Caches = map[string]int64{}
	for _, id := range projects {
		if size, ok := e.cacheBytes(ctx, s, id); ok {
			obs.Caches[id] = size
		} else {
			obs.Caches[id] = -1
		}
	}
	for _, id := range unread {
		obs.Caches[id] = -1
	}
	obs.CachesScanned = ctx.Err() == nil
}

func (e *storeWorker) cacheBytes(ctx context.Context, s servedStore, project string) (int64, bool) {
	key := s.decl.ID + ":" + project
	e.mu.Lock()
	known, ok := e.cacheSized[key]
	e.mu.Unlock()
	if ok && time.Since(known.at) < cacheMeasureEvery {
		return known.bytes, true
	}
	size, err := s.fs.Size(ctx, kindPath(s.fs, s.decl.Root, kindCache, project))
	if err != nil {
		return 0, false
	}
	e.mu.Lock()
	if e.cacheSized == nil {
		e.cacheSized = map[string]cacheSize{}
	}
	e.cacheSized[key] = cacheSize{bytes: size, at: time.Now()}
	e.mu.Unlock()
	return size, true
}

func (e *storeWorker) evictCache(ctx context.Context, s servedStore, o store.EvictionOrder) error {
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	if e.projectRunsHere(o.ObjectID) {
		return fmt.Errorf("%w: an attempt of project %s launched here uses it", errEvictInUse, o.ObjectID)
	}
	if unsure := e.cacheUseUnsure(); len(unsure) != 0 {
		e.Logger.Info("cache eviction held: attempts taken over from records of an older agent do not say which cache they use", "cache", o.ObjectID, "store_id", s.decl.ID, "attempts", unsure)
		return fmt.Errorf("%w: attempts %s, taken over from records that do not name their cache, may use it", errEvictInUse, strings.Join(unsure, ", "))
	}
	if err := s.fs.RemoveKind(ctx, s.decl.Root, kindCache, kindPath(s.fs, s.decl.Root, kindCache, o.ObjectID), o.ObjectID, false); err != nil {
		return err
	}
	e.mu.Lock()
	delete(e.cacheSized, s.decl.ID+":"+o.ObjectID)
	e.mu.Unlock()
	return nil
}

func (e *Local) projectRunsHere(project string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.cacheUsers[project]) > 0
}

func (e *Local) useCache(project, attemptID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cacheUsers == nil {
		e.cacheUsers = map[string]map[string]bool{}
	}
	if e.cacheUsers[project] == nil {
		e.cacheUsers[project] = map[string]bool{}
	}
	e.cacheUsers[project][attemptID] = true
}

func (e *Local) cacheOf(launch *store.Launch) *string {
	e.mu.Lock()
	defer e.mu.Unlock()
	project := ""
	if _, made := e.caches[launch.Attempt.ID]; made {
		project = launch.Execution.ProjectScopeID
	}
	return &project
}

func (e *Local) adoptCacheUseLocked(r AttemptRecord) {
	switch {
	case r.Cache == nil:
		if e.cacheUnsure == nil {
			e.cacheUnsure = map[string]bool{}
		}
		e.cacheUnsure[r.AttemptID] = true
	case *r.Cache != "":
		if e.cacheUsers == nil {
			e.cacheUsers = map[string]map[string]bool{}
		}
		if e.cacheUsers[*r.Cache] == nil {
			e.cacheUsers[*r.Cache] = map[string]bool{}
		}
		e.cacheUsers[*r.Cache][r.AttemptID] = true
	}
}

func (e *Local) cacheUseUnsure() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	ids := make([]string, 0, len(e.cacheUnsure))
	for id := range e.cacheUnsure {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (e *Local) endCacheUseLocked(attemptID string) {
	delete(e.cacheUnsure, attemptID)
	for project, users := range e.cacheUsers {
		delete(users, attemptID)
		if len(users) == 0 {
			delete(e.cacheUsers, project)
		}
	}
}
