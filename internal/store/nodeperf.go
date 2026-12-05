package store

import (
	"context"
	"sync"
	"time"

	"kairo/internal/store/plan"
)

type nodePerf = plan.NodePerf

const perfReload = 10 * time.Minute

type perfCache struct {
	mu     sync.Mutex
	perf   *nodePerf
	loaded time.Time
}

func (s *Store) nodePerf(ctx context.Context) *nodePerf {
	c := &s.perf
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.perf != nil && time.Since(c.loaded) < perfReload {
		return c.perf
	}
	p, err := loadNodePerf(ctx, s.db)
	if err != nil {
		if c.perf == nil {
			return &nodePerf{}
		}
		return c.perf
	}
	c.perf, c.loaded = p, time.Now()
	return p
}

func loadNodePerf(ctx context.Context, q queryer) (*nodePerf, error) {
	return plan.LoadNodePerf(ctx, q)
}

func linkKey(a, b string) [2]string { return plan.LinkKey(a, b) }
