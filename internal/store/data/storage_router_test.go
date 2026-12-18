package data

import (
	"testing"
	"time"
)

func TestRouteObjectTwoStageClassification(t *testing.T) {
	threshold := int64(64 << 20)

	temporal := RouteObject(RouteInput{
		ObjectID:     "obj_tmp",
		Kind:         ObjectOutput,
		Lifecycle:    LifecycleTemporal,
		ContentBytes: 100 << 20,
		HasProducer:  true,
		Reproducible: true,
	}, threshold, false)
	if temporal.Lane != LaneComputeBacked || temporal.Action != ActionEvictByValue {
		t.Fatalf("expected compute-backed evict-by-value, got %+v", temporal)
	}

	snapTemp := RouteObject(RouteInput{
		ObjectID:          "obj_snap_tmp",
		Kind:              ObjectRunSnapshot,
		Lifecycle:         LifecycleDurable,
		PackBytes:         80 << 20,
		Copies:            1,
		HasTemporalOutput: true,
	}, threshold, false)
	if snapTemp.Lane != LaneCheckpointChain || snapTemp.Action != ActionReclaimTemporalSnapshot || !snapTemp.Reclaimable {
		t.Fatalf("expected reclaimable temporal snapshot, got %+v", snapTemp)
	}

	snapWallHeld := RouteObject(RouteInput{
		ObjectID:         "obj_snap_wall",
		Kind:             ObjectRunSnapshot,
		Lifecycle:        LifecycleDurable,
		PackBytes:        80 << 20,
		Copies:           1,
		HasDurableOutput: true,
		TaskState:        "succeeded",
		BehindWall:       true,
	}, threshold, false)
	if snapWallHeld.Reclaimable || snapWallHeld.Action != ActionKeepActiveSnapshot {
		t.Fatalf("expected wall-held snapshot to stay kept when releaseWalls=false, got %+v", snapWallHeld)
	}

	snapWallReleased := RouteObject(RouteInput{
		ObjectID:         "obj_snap_wall",
		Kind:             ObjectRunSnapshot,
		Lifecycle:        LifecycleDurable,
		PackBytes:        80 << 20,
		Copies:           1,
		HasDurableOutput: true,
		TaskState:        "succeeded",
		BehindWall:       true,
	}, threshold, true)
	if !snapWallReleased.Reclaimable || snapWallReleased.Action != ActionReclaimCompletedSnapshot {
		t.Fatalf("expected wall-held succeeded snapshot to be reclaimable when releaseWalls=true, got %+v", snapWallReleased)
	}

	largeImport := RouteObject(RouteInput{
		ObjectID:     "obj_imp_big",
		Kind:         ObjectImport,
		Lifecycle:    LifecycleDurable,
		PackBytes:    200 << 20,
		ContentBytes: 250 << 20,
		Copies:       1,
	}, threshold, false)
	if largeImport.Lane != LaneDurableRetained || largeImport.StorageFormat != StorageFormatCASBlob || largeImport.Action != ActionCompactCAS {
		t.Fatalf("expected large import to route to durable-retained cas-blob, got %+v", largeImport)
	}

	smallImport := RouteObject(RouteInput{
		ObjectID:     "obj_imp_small",
		Kind:         ObjectImport,
		Lifecycle:    LifecycleDurable,
		PackBytes:    2 << 20,
		ContentBytes: 4 << 20,
		Copies:       1,
	}, threshold, false)
	if smallImport.Lane != LaneDurableRetained || smallImport.StorageFormat != StorageFormatInlineTar || smallImport.Action != ActionKeepInline {
		t.Fatalf("expected small import to stay inline-tar, got %+v", smallImport)
	}
}

func TestValueGraphExponentialDecayPreventsStaleTrainingLeafStarvation(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	tenGiB := int64(10) << 30
	g := &ValueGraph{
		Now:      now,
		HalfLife: 2 * time.Hour,
		Objects: map[string]*ValueObject{
			"old_train": {
				ID:             "old_train",
				Kind:           ObjectOutput,
				Lifecycle:      LifecycleTemporal,
				ProducerTaskID: "t_old",
				ContentBytes:   tenGiB,
				ExecSeconds:    40 * 3600,
				ExecKnown:      true,
				ExecNode:       "n1",
				Reproducible:   true,
				CreatedAt:      now.Add(-48 * time.Hour),
				LastUsedAt:     now.Add(-48 * time.Hour),
			},
			"fresh_work": {
				ID:             "fresh_work",
				Kind:           ObjectOutput,
				Lifecycle:      LifecycleTemporal,
				ProducerTaskID: "t_fresh",
				ContentBytes:   tenGiB,
				ExecSeconds:    300,
				ExecKnown:      true,
				ExecNode:       "n1",
				Reproducible:   true,
				CreatedAt:      now.Add(-5 * time.Minute),
				LastUsedAt:     now.Add(-5 * time.Minute),
			},
		},
		Locations: []ObjectLocation{
			{EvictKind: EvictTemporal, ObjectID: "old_train", StoreID: "v1", NodeID: "n1", Bytes: tenGiB, LastUsed: now.Add(-48 * time.Hour)},
			{EvictKind: EvictTemporal, ObjectID: "fresh_work", StoreID: "v1", NodeID: "n1", Bytes: tenGiB, LastUsed: now.Add(-5 * time.Minute)},
		},
	}

	evicted := g.SelectEvictions("v1", tenGiB)
	if len(evicted) != 1 || evicted[0].ObjectID != "old_train" {
		t.Fatalf("expected 48h-stale 40h training leaf to be evicted before 5m-fresh 5m working object, got %+v", evicted)
	}
}
