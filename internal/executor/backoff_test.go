package executor

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"kairo/internal/provider"
	"kairo/internal/store"
)

type countingProvider struct {
	id       string
	observed int
	fail     error
	released int
}

func (p *countingProvider) ID() string { return p.id }
func (p *countingProvider) Observe(context.Context) (provider.Snapshot, error) {
	p.observed++
	return provider.Snapshot{}, p.fail
}
func (p *countingProvider) Prepare(context.Context, store.ResourceInstance) error { return nil }
func (p *countingProvider) Release(context.Context, store.ResourceInstance) error {
	p.released++
	return p.fail
}

type fakeUpkeep struct {
	Coordinator
	mu         sync.Mutex
	applyFail  map[string]bool
	applied    map[string]int
	candidates []store.QuiescenceCandidate
	finalized  []string
}

func (f *fakeUpkeep) ApplyObservationBatch(_ context.Context, providerID string, _ []store.ResourceInstance, _ []store.Observation, _ []store.ExternalClaim) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied[providerID]++
	if f.applyFail[providerID] {
		return errors.New("statement timeout")
	}
	return nil
}

func (f *fakeUpkeep) ListQuiescenceCandidates(context.Context, string) ([]store.QuiescenceCandidate, error) {
	return f.candidates, nil
}

func (f *fakeUpkeep) FinalizeQuiescence(_ context.Context, attemptID, _ string, _ int64) error {
	f.finalized = append(f.finalized, attemptID)
	return nil
}

func TestAProviderThatFailsIsRetriedLaterAndDoesNotStopTheOthers(t *testing.T) {
	st := &fakeUpkeep{applyFail: map[string]bool{"disk": true}, applied: map[string]int{}}
	var logs bytes.Buffer
	e := storesExecutor(t, st, &logs)
	e.ObservationInterval = time.Hour
	gpu, disk, host := &countingProvider{id: "gpu", fail: errors.New("nvidia-smi: exit status 9")}, &countingProvider{id: "disk"}, &countingProvider{id: "host"}
	e.Providers = map[string]provider.Provider{"gpu": gpu, "disk": disk, "host": host}
	ctx := context.Background()
	e.observeProviders(ctx)
	if gpu.observed != 1 || disk.observed != 1 || host.observed != 1 || st.applied["host"] != 1 || st.applied["disk"] != 1 {
		t.Fatalf("observed %d %d %d, applied %v", gpu.observed, disk.observed, host.observed, st.applied)
	}
	e.observeProviders(ctx)
	if gpu.observed != 1 || disk.observed != 1 || host.observed != 2 {
		t.Fatalf("failing providers observed again within their pause: %d %d %d", gpu.observed, disk.observed, host.observed)
	}
	if !strings.Contains(logs.String(), "observation not applied") {
		t.Fatalf("logs:\n%s", logs.String())
	}
	delete(st.applyFail, "disk")
	gpu.fail = nil
	e.observeRetry["gpu"] = backoff{delay: time.Hour}
	e.observeRetry["disk"] = backoff{delay: time.Hour}
	e.observeProviders(ctx)
	if gpu.observed != 2 || disk.observed != 2 || len(e.observeRetry) != 0 {
		t.Fatalf("providers not observed after their pause, or still paused: %d %d %v", gpu.observed, disk.observed, e.observeRetry)
	}
}

func TestAQuiescenceThatFailsIsRetriedLaterAndDoesNotStopTheOthers(t *testing.T) {
	broken := &countingProvider{id: "gpu", fail: errors.New("nvidia-smi: exit status 9")}
	st := &fakeUpkeep{applied: map[string]int{}, candidates: []store.QuiescenceCandidate{
		{Attempt: store.Attempt{ID: "att_bad"}, Lease: store.Lease{ID: "lease_bad"}, Resources: []store.ResourceInstance{{ID: "gpu0", ProviderID: "gpu"}}},
		{Attempt: store.Attempt{ID: "att_good"}, Lease: store.Lease{ID: "lease_good"}},
	}}
	var logs bytes.Buffer
	e := storesExecutor(t, st, &logs)
	e.Providers = map[string]provider.Provider{"gpu": broken}
	ctx := context.Background()
	if err := e.reconcileQuiescence(ctx); err != nil {
		t.Fatal(err)
	}
	if len(st.finalized) != 1 || st.finalized[0] != "att_good" || broken.released != 1 {
		t.Fatalf("finalized %v, released %d", st.finalized, broken.released)
	}
	if err := e.reconcileQuiescence(ctx); err != nil {
		t.Fatal(err)
	}
	if broken.released != 1 {
		t.Fatalf("a failed release retried within its pause: %d", broken.released)
	}
	broken.fail = nil
	e.quiesceRetry["att_bad"] = backoff{delay: time.Second}
	st.candidates = st.candidates[:1]
	if err := e.reconcileQuiescence(ctx); err != nil {
		t.Fatal(err)
	}
	if broken.released != 2 || len(st.finalized) != 3 || len(e.quiesceRetry) != 0 {
		t.Fatalf("released %d, finalized %v, paused %v", broken.released, st.finalized, e.quiesceRetry)
	}
}
