package store

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestPruneObservationsKeepsEachResourcesLatest(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node", ProviderID: "gpu-provider", Kind: "gpu", StableIdentity: "GPU-1", AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	old := time.Now().UTC().Add(-3 * time.Hour)
	observe := func(resource string, at time.Time) {
		t.Helper()
		if err := store.RecordObservation(ctx, Observation{ResourceID: resource, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(15 * time.Second).Format(time.RFC3339Nano)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`DELETE FROM resource_observations WHERE resource_id IN('gpu-0','gpu-1')`); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 12000; i++ {
		observe("gpu-0", old.Add(time.Duration(i)*time.Millisecond))
	}
	for i := 0; i < 3; i++ {
		observe("gpu-1", old.Add(time.Duration(i)*time.Second))
	}
	fresh := time.Now().UTC()
	observe("gpu-0", fresh.Add(-time.Minute))
	observe("gpu-0", fresh)

	count := func(resource string) int {
		var n int
		if err := store.db.QueryRow(`SELECT COUNT(*) FROM resource_observations WHERE resource_id=$1`, resource).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before0 := count("gpu-0")
	removed, err := store.PruneObservations(ctx, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if got := count("gpu-1"); got != 1 {
		t.Fatalf("gpu-1 kept %d rows, want its latest only", got)
	}
	if got := count("gpu-0"); got != before0-12000 {
		t.Fatalf("gpu-0 kept %d of %d rows (removed %d)", got, before0, removed)
	}
	if removed != 12000+2 {
		t.Fatalf("removed %d rows", removed)
	}
	var latestGPU1 string
	if err := store.db.QueryRow(`SELECT observed_at FROM resource_observations WHERE resource_id='gpu-1'`).Scan(&latestGPU1); err != nil {
		t.Fatal(err)
	}
	if latestGPU1 != old.Add(2*time.Second).Format(time.RFC3339Nano) {
		t.Fatalf("gpu-1 kept %s, not its latest", latestGPU1)
	}
	if removed, err = store.PruneObservations(ctx, time.Hour); err != nil || removed != 0 {
		t.Fatalf("second pass removed %d (%v)", removed, err)
	}
	resources, err := store.ListResourceStatus(ctx)
	if err != nil || len(resources) != 2 {
		t.Fatalf("status after pruning: %+v %v", resources, err)
	}
}

func TestCompactPrunesInBatchesAndKeepsTheLatest(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	old := time.Now().UTC().Add(-3 * time.Hour)
	if _, err := store.testExec(`INSERT INTO resource_observations(resource_id,observed_at,valid_until,evidence_json)
		SELECT 'gpu-0',to_char(($1::timestamptz+i*interval '1 millisecond') AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),$1,$2
		FROM generate_series(0,2*$3::int) i ORDER BY i`, old.Format(time.RFC3339Nano), `{"padding":"`+strings.Repeat("x", 200)+`"}`, pruneBatch); err != nil {
		t.Fatal(err)
	}
	removed, err := store.Compact(ctx)
	if err != nil || removed != 2*pruneBatch {
		t.Fatalf("compact removed %d: %v", removed, err)
	}
	var n int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM resource_observations WHERE resource_id='gpu-0'`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("gpu-0 rows after compact: %d %v", n, err)
	}
}
