package executor

import (
	"sync"
	"time"
)

type storeWorker struct {
	*Local

	mu      sync.Mutex
	claimed map[string]int64

	stores         []servedStore
	storesAt       time.Time
	storesKnown    bool
	storesWarned   bool
	storeReportAt  time.Time
	storeReporting bool

	scratchSized    map[string]int64
	scratchSettleAt time.Time
	scratchSettling bool
	scratchProblems map[string]string

	outputSized map[string]int64

	cacheSized map[string]cacheSize

	raws    map[string]*rawCache
	rawInit sync.Mutex

	packs           round
	copies          round
	fetches         round
	deletions       round
	evictions       round
	scrubs          round
	inventories     round
	sourceCleanups  round
	containerSweeps round
}

func (e *Local) storeWork() *storeWorker {
	e.swOnce.Do(func() { e.sw = &storeWorker{Local: e} })
	return e.sw
}

func (e *Local) attemptRunsHere(attemptID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.running[attemptID]
	return ok
}

func (e *Local) runRunsHere(runID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, run := range e.outputRuns {
		if run == runID {
			return true
		}
	}
	return false
}

func (e *storeWorker) sweepSoon() {
	e.mu.Lock()
	e.containerSweeps.at = time.Time{}
	e.mu.Unlock()
}

func (e *storeWorker) forgetOutputSize(runID string) {
	e.mu.Lock()
	delete(e.outputSized, runID)
	e.mu.Unlock()
}
