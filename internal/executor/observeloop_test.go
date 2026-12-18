package executor

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kairo/internal/provider"
	"kairo/internal/store"
)

type pacedProvider struct {
	id       string
	took     time.Duration
	observed atomic.Int64
}

func (p *pacedProvider) ID() string { return p.id }
func (p *pacedProvider) Observe(ctx context.Context) (provider.Snapshot, error) {
	p.observed.Add(1)
	select {
	case <-ctx.Done():
	case <-time.After(p.took):
	}
	return provider.Snapshot{}, nil
}
func (p *pacedProvider) Prepare(context.Context, store.ResourceInstance) error { return nil }
func (p *pacedProvider) Release(context.Context, store.ResourceInstance) error { return nil }

func TestASlowProviderDoesNotHoldUpTheOthersObservations(t *testing.T) {
	st := &fakeUpkeep{applyFail: map[string]bool{}, applied: map[string]int{}}
	var discard bytes.Buffer
	var logs syncBuffer
	e := storesExecutor(t, st, &discard)
	e.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	e.ObservationInterval = 20 * time.Millisecond
	slow, disk := &pacedProvider{id: "gpu", took: 2 * time.Second}, &pacedProvider{id: "disk"}
	e.Providers = map[string]provider.Provider{"gpu": slow, "disk": disk}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for id, p := range e.Providers {
		go e.observeLoop(ctx, id, p)
	}
	deadline := time.Now().Add(5 * time.Second)
	for disk.observed.Load() < 10 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n, m := disk.observed.Load(), slow.observed.Load(); n < 10 || m > 2 {
		t.Fatalf("the disk observed %d times while the slow provider was observed %d times", n, m)
	}
	slowGPU := func() bool {
		for _, line := range strings.Split(logs.String(), "\n") {
			if strings.Contains(line, "provider observation slow") && strings.Contains(line, "provider_id=gpu") {
				return true
			}
		}
		return false
	}
	for time.Now().Before(deadline) && !slowGPU() {
		time.Sleep(10 * time.Millisecond)
	}
	if !slowGPU() {
		t.Fatalf("a slow round not said:\n%s", logs.String())
	}
}
