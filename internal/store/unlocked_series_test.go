package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"kairo/internal/store/dbtx"
)

func gpu0() ResourceInstance {
	return ResourceInstance{ID: "gpu-0", NodeID: "node", ProviderID: "gpu-provider", Kind: "gpu", StableIdentity: "GPU-0", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}
}

func gpuObservation(at time.Time) Observation {
	total, free := int64(24<<30), int64(22<<30)
	return Observation{ResourceID: "gpu-0", ObservedAt: at.UTC().Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).UTC().Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}
}

func TestTimeSeriesFromAgentsDoNotWaitBehindTheWriterLock(t *testing.T) {
	store, _, launch := startCooperativeExecution(t, "series-unlocked")
	ctx := context.Background()
	addTestDisk(t, store, "node", "D:")
	disk := ResourceInstance{ID: "node-disk-D:", NodeID: "node", ProviderID: "node-fs", Kind: "disk", StableIdentity: "D:", Binding: json.RawMessage(`{}`), AdminState: "enabled"}
	diskObservation := func(at time.Time) Observation {
		total, free := int64(100<<30), int64(60<<30)
		return Observation{ResourceID: disk.ID, ObservedAt: at.UTC().Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).UTC().Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}
	}
	holder, err := store.beginWrite(dbtx.WithHolder(ctx, "a long planning pass"))
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	ram := int64(1 << 30)
	writes := map[string]func() error{
		"an observation that changes nothing planning reads": func() error {
			return store.ApplyObservationBatch(ctx, "gpu-provider", []ResourceInstance{gpu0()}, []Observation{gpuObservation(time.Now().Add(time.Second))}, nil)
		},
		"a disk observation that retires and returns nothing": func() error {
			return store.ApplyObservationBatch(ctx, "node-fs", []ResourceInstance{disk}, []Observation{diskObservation(time.Now().Add(time.Second))}, nil)
		},
		"attempt usage": func() error {
			return store.RecordAttemptUsage(ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &ram})
		},
		"an executor marked seen while it asks what to quiesce": func() error {
			_, err := store.ListQuiescenceCandidates(ctx, launch.Lease.ExecutorID)
			return err
		},
		"device samples": func() error {
			_, err := store.RecordControllerSamples(ctx, "node", []ControllerSample{{DeviceID: "cpu", ObservedAt: time.Now().UTC().Format(time.RFC3339Nano), ValidUntil: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)}})
			return err
		},
	}
	for name, write := range writes {
		done := make(chan error, 1)
		go func() { done <- write() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s waited behind the writer lock", name)
		}
	}
	changed := gpu0()
	changed.Attributes = json.RawMessage(`{"model":"a new card"}`)
	done := make(chan error, 1)
	go func() {
		done <- store.ApplyObservationBatch(ctx, "gpu-provider", []ResourceInstance{changed}, []Observation{gpuObservation(time.Now().Add(2 * time.Second))}, nil)
	}()
	select {
	case err := <-done:
		t.Fatalf("an observation that changes a GPU's record did not wait for the writer lock: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	holder.Rollback()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("an observation that changes a GPU's record never went through")
	}
	var attributes string
	var observations, usage int
	if err := store.db.QueryRowContext(ctx, `SELECT attributes_json,(SELECT COUNT(*) FROM resource_observations WHERE resource_id='gpu-0'),(SELECT COUNT(*) FROM attempt_usage WHERE attempt_id=$1) FROM resource_instances WHERE id='gpu-0'`, launch.Attempt.ID).
		Scan(&attributes, &observations, &usage); err != nil {
		t.Fatal(err)
	}
	if attributes != `{"model":"a new card"}` || observations < 3 || usage != 1 {
		t.Fatalf("attributes %s, %d observations, %d usage rows", attributes, observations, usage)
	}
}

func TestTimeSeriesWritesRunAlongsidePlanning(t *testing.T) {
	store, _, launch := startCooperativeExecution(t, "series-alongside")
	ctx := context.Background()
	const rounds = 20
	start := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, 3*rounds)
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := range rounds {
			if err := store.ApplyObservationBatch(ctx, "gpu-provider", []ResourceInstance{gpu0()}, []Observation{gpuObservation(start.Add(time.Duration(i+1) * time.Second))}, nil); err != nil {
				errs <- fmt.Errorf("observation %d: %w", i, err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := range rounds {
			ram := int64(i+1) << 20
			if err := store.RecordAttemptUsage(ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &ram}); err != nil {
				errs <- fmt.Errorf("usage %d: %w", i, err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := range rounds {
			if err := store.ReconcileProjectTasks(ctx); err != nil {
				errs <- fmt.Errorf("planning %d: %w", i, err)
			}
			if _, err := store.ReserveNext(ctx, "executor"); err != nil {
				errs <- fmt.Errorf("reserve %d: %w", i, err)
			}
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	var observations int
	var ram int64
	if err := store.db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM resource_observations WHERE resource_id='gpu-0' AND observed_at::timestamptz>$1::timestamptz),(SELECT ram_bytes FROM attempt_usage WHERE attempt_id=$2)`,
		start.UTC().Format(time.RFC3339Nano), launch.Attempt.ID).Scan(&observations, &ram); err != nil {
		t.Fatal(err)
	}
	if observations != rounds || ram != int64(rounds)<<20 {
		t.Fatalf("%d observations of %d, last RAM %d", observations, rounds, ram)
	}
}
