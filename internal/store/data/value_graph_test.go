package data

import (
	"math"
	"testing"
	"time"
)

const giB = int64(1 << 30)

func TestValueGraphUsesRemainingAncestorsNotHistoricalLineage(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	g := &ValueGraph{
		Now: now,
		Objects: map[string]*ValueObject{
			"anc": {
				ID: "anc", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_anc", ContentBytes: 10 * giB,
				ExecSeconds: 100 * 3600, ExecKnown: true, ExecNode: "n1",
				CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
			"child": {
				ID: "child", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_child", ContentBytes: 10 * giB,
				ExecSeconds: 60, ExecKnown: true, ExecNode: "n1",
				Inputs:    []string{"anc"},
				CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
		},
		Locations: []ObjectLocation{
			{EvictKind: EvictTemporal, ObjectID: "anc", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "child", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
		},
	}

	childScore := g.ScoreCandidate(g.Locations[1], nil)
	ancScore := g.ScoreCandidate(g.Locations[0], nil)
	if !childScore.Evictable || !ancScore.Evictable {
		t.Fatalf("expected both evictable: child=%+v anc=%+v", childScore, ancScore)
	}
	if math.Abs(childScore.RegenSeconds-60) > 1e-6 {
		t.Fatalf("child regen with ancestor present = %v, want 60s", childScore.RegenSeconds)
	}
	if math.Abs(ancScore.RegenSeconds-360000) > 1e-6 {
		t.Fatalf("ancestor regen = %v, want 360000s", ancScore.RegenSeconds)
	}
	chosen := g.SelectEvictions("s1", 10*giB)
	if len(chosen) != 1 || chosen[0].ObjectID != "child" {
		t.Fatalf("evicted %+v, want [child]", chosen)
	}

	removedBoth := map[locationKey]bool{g.Locations[0].key(): true, g.Locations[1].key(): true}
	costWithoutBoth, ok := g.MaterializeCost("child", "n1", removedBoth)
	if !ok || math.Abs(costWithoutBoth-(360000+60)) > 1e-6 {
		t.Fatalf("child regen without ancestor = %v (%v), want 360060", costWithoutBoth, ok)
	}
}

func TestValueGraphPrioritizesSharedIntermediateOverEqualSizeLeaf(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	g := &ValueGraph{
		Now: now,
		Objects: map[string]*ValueObject{
			"raw": {
				ID: "raw", Kind: ObjectImport, Lifecycle: LifecycleDurable,
				ContentBytes: 5 * giB, PackBytes: 5 * giB, CreatedAt: now, Reproducible: true,
			},
			"mid": {
				ID: "mid", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_mid", ContentBytes: 10 * giB,
				ExecSeconds: 600, ExecKnown: true, ExecNode: "n1",
				Inputs: []string{"raw"}, CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
			"leaf": {
				ID: "leaf", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_leaf", ContentBytes: 10 * giB,
				ExecSeconds: 3600, ExecKnown: true, ExecNode: "n1",
				Inputs: []string{"mid"}, CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
		},
		Locations: []ObjectLocation{
			{EvictKind: "durable", ObjectID: "raw", StoreID: "nas", NodeID: "n1", Bytes: 5 * giB, Durable: true},
			{EvictKind: EvictTemporal, ObjectID: "mid", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "leaf", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
		},
		Pending: []PendingDemand{
			{ObjectID: "mid", NodeID: "n1", Count: 100},
		},
	}

	midScore := g.ScoreCandidate(g.Locations[1], nil)
	leafScore := g.ScoreCandidate(g.Locations[2], nil)
	if midScore.DownstreamCount != 100 {
		t.Fatalf("mid downstream count = %d, want 100", midScore.DownstreamCount)
	}
	if *midScore.ValuePerGiB <= *leafScore.ValuePerGiB {
		t.Fatalf("mid value (%v) should exceed leaf value (%v)", *midScore.ValuePerGiB, *leafScore.ValuePerGiB)
	}
	chosen := g.SelectEvictions("s1", 10*giB)
	if len(chosen) != 1 || chosen[0].ObjectID != "leaf" {
		t.Fatalf("evicted %+v, want [leaf]", chosen)
	}
}

func TestValueGraphEvictsCheapIntermediateWhenExpensiveLeafIsStored(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	g := &ValueGraph{
		Now: now,
		Objects: map[string]*ValueObject{
			"mid": {
				ID: "mid", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_mid", ContentBytes: 10 * giB,
				ExecSeconds: 60, ExecKnown: true, ExecNode: "n1",
				CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
			"leaf": {
				ID: "leaf", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_leaf", ContentBytes: 10 * giB,
				ExecSeconds: 36000, ExecKnown: true, ExecNode: "n1",
				Inputs: []string{"mid"}, CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
		},
		Locations: []ObjectLocation{
			{EvictKind: EvictTemporal, ObjectID: "mid", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "leaf", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
		},
	}

	chosen := g.SelectEvictions("s1", 10*giB)
	if len(chosen) != 1 || chosen[0].ObjectID != "mid" {
		t.Fatalf("evicted %+v, want [mid] because stored leaf shields itself", chosen)
	}
}

func TestValueGraphDoesNotDoubleCountDiamondAncestors(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	g := &ValueGraph{
		Now: now,
		Objects: map[string]*ValueObject{
			"a": {ID: "a", Lifecycle: LifecycleTemporal, ProducerTaskID: "ta", ContentBytes: giB, ExecSeconds: 1000, ExecKnown: true, ExecNode: "n1", Reproducible: true},
			"b": {ID: "b", Lifecycle: LifecycleTemporal, ProducerTaskID: "tb", ContentBytes: giB, ExecSeconds: 100, ExecKnown: true, ExecNode: "n1", Inputs: []string{"a"}, Reproducible: true},
			"c": {ID: "c", Lifecycle: LifecycleTemporal, ProducerTaskID: "tc", ContentBytes: giB, ExecSeconds: 200, ExecKnown: true, ExecNode: "n1", Inputs: []string{"a"}, Reproducible: true},
			"d": {ID: "d", Lifecycle: LifecycleTemporal, ProducerTaskID: "td", ContentBytes: giB, ExecSeconds: 50, ExecKnown: true, ExecNode: "n1", Inputs: []string{"b", "c"}, Reproducible: true},
		},
	}

	cost, ok := g.MaterializeCost("d", "n1", nil)
	want := 1000.0 + 100.0 + 200.0 + 50.0
	if !ok || math.Abs(cost-want) > 1e-6 {
		t.Fatalf("diamond cost = %v (%v), want %v", cost, ok, want)
	}
}

func TestValueGraphUpdatesMarginalValueSequentiallyAcrossEvictions(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	g := &ValueGraph{
		Now: now,
		Objects: map[string]*ValueObject{
			"a": {ID: "a", Lifecycle: LifecycleTemporal, ProducerTaskID: "ta", ContentBytes: 10 * giB, ExecSeconds: 1000, ExecKnown: true, ExecNode: "n1", CreatedAt: now, LastUsedAt: now, Reproducible: true},
			"b": {ID: "b", Lifecycle: LifecycleTemporal, ProducerTaskID: "tb", ContentBytes: 10 * giB, ExecSeconds: 200, ExecKnown: true, ExecNode: "n1", Inputs: []string{"a"}, CreatedAt: now, LastUsedAt: now, Reproducible: true},
			"c": {ID: "c", Lifecycle: LifecycleTemporal, ProducerTaskID: "tc", ContentBytes: 10 * giB, ExecSeconds: 1100, ExecKnown: true, ExecNode: "n1", CreatedAt: now, LastUsedAt: now, Reproducible: true},
		},
		Locations: []ObjectLocation{
			{EvictKind: EvictTemporal, ObjectID: "a", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "b", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "c", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
		},
		Pending: []PendingDemand{
			{ObjectID: "b", NodeID: "n1", Count: 2},
		},
	}

	chosen := g.SelectEvictions("s1", 20*giB)
	if len(chosen) != 2 || chosen[0].ObjectID != "b" || chosen[1].ObjectID != "c" {
		t.Fatalf("sequential evictions = %+v, want [b, c] (evicting b must boost a above c)", chosen)
	}
}

func TestValueGraphWeighsHeterogeneousNetworkAndComputeSpeed(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	g := &ValueGraph{
		Now: now,
		LinkBPS: func(src, dst string) float64 {
			if src == "org" || dst == "org" {
				return 10e6
			}
			return 200e6
		},
		NodeSpeed: func(node string, usesGPU bool) float64 {
			if node == "fast" {
				return 2.0
			}
			return 1.0
		},
		Objects: map[string]*ValueObject{
			"wan_model": {
				ID: "wan_model", Kind: ObjectImport, Lifecycle: LifecycleDurable,
				ContentBytes: 10 * giB, PackBytes: 10 * giB, CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
			"lan_data": {
				ID: "lan_data", Kind: ObjectImport, Lifecycle: LifecycleDurable,
				ContentBytes: 10 * giB, PackBytes: 10 * giB, CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
			"fast_temp": {
				ID: "fast_temp", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_fast", ContentBytes: 10 * giB,
				ExecSeconds: 30, ExecKnown: true, ExecNode: "fast", UsesGPU: true,
				CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
			"peer_temp": {
				ID: "peer_temp", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_peer", ContentBytes: 10 * giB,
				ExecSeconds: 7200, ExecKnown: true, ExecNode: "fast", UsesGPU: true,
				CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
		},
		Locations: []ObjectLocation{
			{EvictKind: "durable", ObjectID: "wan_model", StoreID: "nas-org", NodeID: "org", Bytes: 10 * giB, Durable: true},
			{EvictKind: "durable", ObjectID: "lan_data", StoreID: "nas-lan", NodeID: "lan", Bytes: 10 * giB, Durable: true},
			{EvictKind: EvictPlacement, ObjectID: "wan_model", StoreID: "s-fast", NodeID: "fast", Bytes: 10 * giB, LastUsed: now},
			{EvictKind: EvictPlacement, ObjectID: "lan_data", StoreID: "s-fast", NodeID: "fast", Bytes: 10 * giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "fast_temp", StoreID: "s-fast", NodeID: "fast", Bytes: 10 * giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "peer_temp", StoreID: "s-fast", NodeID: "fast", Bytes: 10 * giB, LastUsed: now},
			{EvictKind: EvictPlacement, ObjectID: "peer_temp", StoreID: "s-lan", NodeID: "lan", Bytes: 10 * giB, LastUsed: now},
		},
	}

	chosen := g.SelectEvictions("s-fast", 30*giB)
	if len(chosen) != 3 {
		t.Fatalf("evicted %d objects, want 3: %+v", len(chosen), chosen)
	}
	if chosen[0].ObjectID != "fast_temp" {
		t.Fatalf("first evicted = %s, want fast_temp (30s rebuild)", chosen[0].ObjectID)
	}
	for _, sc := range chosen {
		if sc.ObjectID == "wan_model" {
			t.Fatalf("wan_model (~1342s WAN fetch) evicted before cheaper LAN/local items: %+v", chosen)
		}
	}
	peerScore := g.ScoreCandidate(g.Locations[5], nil)
	if peerScore.RegenSeconds >= 200 {
		t.Fatalf("peer-replicated temporal regen cost = %v, want LAN transfer (~67s), not 7200s recompute", peerScore.RegenSeconds)
	}

	slowCost, ok := g.MaterializeCost("fast_temp", "slow", nil)
	if !ok || math.Abs(slowCost-60) > 1e-6 {
		t.Fatalf("scaled compute cost on 0.5x slower node = %v (%v), want 60s", slowCost, ok)
	}
}

func TestValueGraphProtectsNonReproducibleAndBrokenAncestorObjects(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	g := &ValueGraph{
		Now: now,
		Objects: map[string]*ValueObject{
			"dropped_raw": {
				ID: "dropped_raw", Kind: ObjectImport, Lifecycle: LifecycleTemporal,
				ContentBytes: giB, Dropped: true, CreatedAt: now, Reproducible: true,
			},
			"orphaned": {
				ID: "orphaned", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_orph", ContentBytes: giB, ExecSeconds: 10, ExecKnown: true,
				Inputs: []string{"dropped_raw"}, CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
			"nonrepro": {
				ID: "nonrepro", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_nr", ContentBytes: giB, ExecSeconds: 10, ExecKnown: true,
				CreatedAt: now, LastUsedAt: now, Reproducible: false, NonReproducibleReason: "differs from previous manifest",
			},
			"missing_prod": {
				ID: "missing_prod", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_gone", ProducerMissing: true, ContentBytes: giB,
				CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
			"last_dur": {
				ID: "last_dur", Kind: ObjectImport, Lifecycle: LifecycleDurable,
				ContentBytes: giB, CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
			"safe": {
				ID: "safe", Kind: ObjectOutput, Lifecycle: LifecycleTemporal,
				ProducerTaskID: "t_safe", ContentBytes: giB, ExecSeconds: 10, ExecKnown: true,
				CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
		},
		Locations: []ObjectLocation{
			{EvictKind: EvictTemporal, ObjectID: "orphaned", StoreID: "s1", NodeID: "n1", Bytes: giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "nonrepro", StoreID: "s1", NodeID: "n1", Bytes: giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "missing_prod", StoreID: "s1", NodeID: "n1", Bytes: giB, LastUsed: now},
			{EvictKind: EvictPlacement, ObjectID: "last_dur", StoreID: "s1", NodeID: "n1", Bytes: giB, LastUsed: now},
			{EvictKind: EvictTemporal, ObjectID: "safe", StoreID: "s1", NodeID: "n1", Bytes: giB, LastUsed: now},
		},
	}

	chosen := g.SelectEvictions("s1", 10*giB)
	if len(chosen) != 1 || chosen[0].ObjectID != "safe" {
		t.Fatalf("evicted %+v, want only [safe]", chosen)
	}
	for _, sc := range g.RankStore("s1") {
		if sc.ObjectID == "safe" && !sc.Evictable {
			t.Fatalf("safe should be evictable: %+v", sc)
		}
		if sc.ObjectID != "safe" && (sc.Evictable || sc.ProtectedReason == "" || sc.ValuePerGiB != nil) {
			t.Fatalf("%s should be protected with nil ValuePerGiB: %+v", sc.ObjectID, sc)
		}
	}
}

func TestValueGraphDecaysStaleExpensiveObjects(t *testing.T) {
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	old := now.Add(-30 * 24 * time.Hour)
	g := &ValueGraph{
		Now:      now,
		HalfLife: 24 * time.Hour,
		Objects: map[string]*ValueObject{
			"stale": {
				ID: "stale", Lifecycle: LifecycleTemporal, ProducerTaskID: "t_old",
				ContentBytes: 10 * giB, ExecSeconds: 3600, ExecKnown: true, ExecNode: "n1",
				CreatedAt: old, LastUsedAt: old, Reproducible: true,
			},
			"fresh": {
				ID: "fresh", Lifecycle: LifecycleTemporal, ProducerTaskID: "t_new",
				ContentBytes: 10 * giB, ExecSeconds: 600, ExecKnown: true, ExecNode: "n1",
				CreatedAt: now, LastUsedAt: now, Reproducible: true,
			},
		},
		Locations: []ObjectLocation{
			{EvictKind: EvictTemporal, ObjectID: "stale", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: old},
			{EvictKind: EvictTemporal, ObjectID: "fresh", StoreID: "s1", NodeID: "n1", Bytes: 10 * giB, LastUsed: now},
		},
	}

	chosen := g.SelectEvictions("s1", 10*giB)
	if len(chosen) != 1 || chosen[0].ObjectID != "stale" {
		t.Fatalf("evicted %+v, want [stale]", chosen)
	}
}
