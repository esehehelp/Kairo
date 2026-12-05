package executor

import (
	"path/filepath"
	"slices"
	"strings"

	"kairo/internal/store"
)

const (
	unownedName  = "unowned"
	unownedLimit = 4096
)

func (e *Local) unownedFor(launch *store.Launch, writable []string) []string {
	s, ok := e.storeWork().storeFor(launch)
	if !ok {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.attemptStores == nil {
		e.attemptStores = map[string]string{}
	}
	e.attemptStores[launch.Attempt.ID] = s.decl.ID
	var out []string
	for _, p := range writable {
		if e.unowned[s.decl.ID][p] {
			out = append(out, p)
		}
	}
	return out
}

func (e *Local) learnUnowned(attemptID string) {
	e.mu.Lock()
	storeID, ok := e.attemptStores[attemptID]
	delete(e.attemptStores, attemptID)
	e.mu.Unlock()
	if !ok {
		return
	}
	body, err := readRegular(filepath.Join(e.containerDir(attemptID), "run", unownedName), unownedLimit)
	if err != nil {
		return
	}
	var learned []string
	e.mu.Lock()
	for _, p := range strings.Split(string(body), "\n") {
		if p = strings.TrimSpace(p); !strings.HasPrefix(p, containerRoot+"/") || e.unowned[storeID][p] {
			continue
		}
		if e.unowned == nil {
			e.unowned = map[string]map[string]bool{}
		}
		if e.unowned[storeID] == nil {
			e.unowned[storeID] = map[string]bool{}
		}
		e.unowned[storeID][p] = true
		learned = append(learned, p)
	}
	e.mu.Unlock()
	if len(learned) != 0 {
		slices.Sort(learned)
		e.Logger.Info("directories on this store do not keep their owner: later attempts here do not hand them over file by file", "store_id", storeID, "paths", learned, "attempt_id", attemptID)
	}
}
