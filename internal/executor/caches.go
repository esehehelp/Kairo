package executor

import (
	"context"
	"fmt"
	"time"

	"kairo/internal/store"
)

// Project caches (store/caches.go, issue #54 (c)): this executor reports
// each project cache directory on the volatile stores it serves with its
// bytes, and removes one when the daemon orders it evicted (only while no
// lease of the project is live on the node), unless an attempt of the
// project it launched still runs, or one is being launched: the cache's
// lock (cacheMu) is held while one is made for a launch and while one is
// removed, so neither finds the other half done.

// cacheMeasureEvery is how often a project cache is measured again.
const cacheMeasureEvery = 30 * time.Minute

// cacheSize is a cache's bytes and when they were measured.
type cacheSize struct {
	bytes int64
	at    time.Time
}

// scanCaches puts the project caches of s in obs.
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

// cacheBytes measures the cache of project on s, at most once every
// cacheMeasureEvery.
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

// evictCache removes the cache of project o.ObjectID from s, unless an
// attempt of the project launched here still runs.
func (e *storeWorker) evictCache(ctx context.Context, s servedStore, o store.EvictionOrder) error {
	e.cacheMu.Lock()
	defer e.cacheMu.Unlock()
	if e.projectRunsHere(o.ObjectID) {
		return fmt.Errorf("%w: an attempt of project %s launched here uses it", errEvictInUse, o.ObjectID)
	}
	if err := s.fs.RemoveKind(ctx, s.decl.Root, kindCache, kindPath(s.fs, s.decl.Root, kindCache, o.ObjectID), o.ObjectID, false); err != nil {
		return err
	}
	e.mu.Lock()
	delete(e.cacheSized, s.decl.ID+":"+o.ObjectID)
	e.mu.Unlock()
	return nil
}

// projectRunsHere reports whether an attempt of project launched by this
// executor instance runs (or is being launched) with its cache.
func (e *Local) projectRunsHere(project string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.cacheUsers[project]) > 0
}

// useCache notes attempt as using its project's cache until it ends.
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

// endCacheUse forgets attempt as a cache's user (e.mu held).
func (e *Local) endCacheUseLocked(attemptID string) {
	for project, users := range e.cacheUsers {
		delete(users, attemptID)
		if len(users) == 0 {
			delete(e.cacheUsers, project)
		}
	}
}
