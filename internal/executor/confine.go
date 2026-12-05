package executor

import (
	"context"
	"errors"
	"path"
	"strings"

	"kairo/internal/store"
)

var kindCache = dirKind{dir: "cache", marker: ".kairo-cache"}

var errConfineHere = errors.New("cannot confine the attempt here")

func (e *Local) makeCache(launch *store.Launch) {
	project := launch.Execution.ProjectScopeID
	if project == "" || !validScratchID(project) {
		return
	}
	s, ok := e.storeWork().storeFor(launch)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), scratchCallTimeout)
	defer cancel()
	e.cacheMu.Lock()
	dir, err := s.fs.CreateKind(ctx, s.decl.Root, kindCache, project)
	if err == nil {
		e.useCache(project, launch.Attempt.ID)
	}
	e.cacheMu.Unlock()
	if err != nil {
		e.Logger.Warn("attempt starts without a cache directory: not made", "attempt_id", launch.Attempt.ID, "store_id", s.decl.ID, "error", err)
		return
	}
	e.mu.Lock()
	if e.caches == nil {
		e.caches = map[string]string{}
	}
	e.caches[launch.Attempt.ID] = dir
	e.mu.Unlock()
}

func (e *Local) cacheEnv(launch *store.Launch) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	dir := e.caches[launch.Attempt.ID]
	delete(e.caches, launch.Attempt.ID)
	if dir == "" {
		return nil
	}
	return []string{"KAIRO_CACHE_DIR=" + dir}
}

func confinedDirs(env []string) (scratch, output, cache string) {
	for _, kv := range env {
		name, value, _ := strings.Cut(kv, "=")
		switch name {
		case "KAIRO_SCRATCH":
			scratch = value
		case "KAIRO_OUTPUT_DIR":
			output = value
		case "KAIRO_CACHE_DIR":
			cache = value
		}
	}
	return scratch, output, cache
}

func setEnv(env []string, name, value string) []string {
	out := env[:0:0]
	for _, kv := range env {
		if envKey(envName(kv)) != envKey(name) {
			out = append(out, kv)
		}
	}
	return append(out, name+"="+value)
}

func detachableWhenRefused(point string) bool {
	clean := path.Clean(point)
	if clean != point || !strings.HasPrefix(clean, "/") {
		return false
	}
	for _, under := range []string{"/sys/", "/proc/"} {
		if strings.HasPrefix(clean, under) && len(clean) > len(under) {
			return true
		}
	}
	return false
}
