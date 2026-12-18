package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/plan"
)

func suspendedBehindHog(t *testing.T) (*Store, string) {
	t.Helper()
	store := landingFixture(t)
	ctx := context.Background()
	first := reserveOn(t, store, "executor")
	if first == nil {
		t.Fatal("train not placed on node")
	}
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: first.Lease.CoordinationEpoch, RunID: first.RunID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + first.RunID}); err != nil {
		t.Fatal(err)
	}
	suspendWith(t, store, first, "/kairo/output/ckpt/step-100")
	hog := schedulerExecutionSpec("hog")
	hog.Scope = ScopePath{Project: "hogs", Queue: "q", Task: "hog"}
	if _, _, err := store.SubmitExecution(ctx, hog); err != nil {
		t.Fatal(err)
	}
	if held := reserveOn(t, store, "executor"); held == nil {
		t.Fatal("hog not placed on node")
	}
	addNode2GPU(t, store)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	return store, first.RunID
}

func continuationOf(t *testing.T, store *Store) string {
	t.Helper()
	var continuation string
	if err := store.db.QueryRow(`SELECT id FROM execution_requests WHERE state='waiting' AND input_continuation_ref='/kairo/output/ckpt/step-100'`).Scan(&continuation); err != nil {
		t.Fatal(err)
	}
	return continuation
}

func TestANodeAMoveFailedToIsTriedAgainAnHourAfterTheFailure(t *testing.T) {
	store, runID := suspendedBehindHog(t)
	ctx := context.Background()
	sizeOutput(t, store, runID, 1<<30)
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	continuation := continuationOf(t, store)
	state, node, _, firstObject := landingState(t, store, continuation)
	if state != data.LandingPacking || node != "node2" {
		t.Fatalf("landing %s %s", state, node)
	}
	if _, err := store.testExec(`UPDATE output_landings SET state='failed',problem='not brought within 1 h of when it was ordered',updated_at=$2 WHERE execution_id=$1`,
		continuation, time.Now().UTC().Add(-50*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{"environment":"native","pack_addr":"192.0.2.1:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	observeGPU(t, store, "gpu-1")
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	if state, node, _, _ := landingState(t, store, continuation); state != data.LandingFailed || node != "node2" {
		t.Fatalf("moved again within the hour onto the node its move failed to: %s %s", state, node)
	}
	if reason, detail := waitOf(t, store, continuation); reason != "output_elsewhere" || !strings.Contains(detail, "node2: bringing its output there failed less than") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	if _, err := store.testExec(`UPDATE output_landings SET updated_at=$2 WHERE execution_id=$1`, continuation, time.Now().UTC().Add(-61*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	observeGPU(t, store, "gpu-1")
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	if state, node, _, objectID := landingState(t, store, continuation); state != data.LandingPacking || node != "node2" || objectID == firstObject {
		t.Fatalf("an hour after its move to the only node matching its labels failed: landing %s %s %s", state, node, objectID)
	}
}

func TestAContinuationWhoseOutputSizeIsUnknownIsNotMoved(t *testing.T) {
	store, runID := suspendedBehindHog(t)
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	continuation := continuationOf(t, store)
	var landings int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM output_landings WHERE execution_id=$1`, continuation).Scan(&landings); err != nil || landings != 0 {
		t.Fatalf("an output of unknown size moved: %d landings %v", landings, err)
	}
	if _, detail := waitOf(t, store, continuation); !strings.Contains(detail, "it does not move: the size of its run's output is not yet known") {
		t.Fatalf("the wait does not say why it did not move: %q", detail)
	}
	sizeOutput(t, store, runID, 1<<30)
	observeGPU(t, store, "gpu-1")
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	if state, node, _, _ := landingState(t, store, continuation); state != data.LandingPacking || node != "node2" {
		t.Fatalf("once its size is known: landing %s %s", state, node)
	}
}

func TestALandingHoldsFromWhenItsOutputAndInputsHaveArrivedFromWhereTheyAre(t *testing.T) {
	stamp := time.Now().UTC()
	known := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	ranks := []planRank{{demand: planDemand{gpus: []gpuDemand{{count: 1, policy: conflictPolicy{External: "wait", Unattributed: "wait", Stale: "wait"}}}}}}
	newModel := func() *planModel {
		return &planModel{stamp: stamp, perf: &nodePerf{Links: map[[2]string]float64{plan.LinkKey("a", "b"): 1e6}},
			gpus:    map[string][]planGPU{"b": {{id: "GPU-B", nodeID: "b", device: "GPU-B", fresh: true, total: known(24 * gib), free: known(24 * gib)}}},
			devices: map[string]*planDevice{"GPU-B": {}},
			leases:  map[string]*planLease{},
		}
	}
	for _, tc := range []struct {
		name   string
		c      func() *planCandidate
		expect func(m *planModel) time.Time
	}{
		{name: "a checkpoint rerun with no output home, its output on a",
			c: func() *planCandidate {
				c := &planCandidate{endsIn: time.Hour}
				c.output = &candidateOutput{landing: &landingView{reason: data.LandingCheckpoint, state: data.LandingBringing, fromRun: "run_from", node: "b", source: "a", bytes: 1e9, created: stamp}}
				return c
			},
			expect: func(m *planModel) time.Time { return stamp.Add(m.transferTime(1e9, "a", "b")) }},
		{name: "a moving continuation whose inputs are brought after its output",
			c: func() *planCandidate {
				c := &planCandidate{endsIn: time.Hour, nodeFromInputs: true, inputCosts: []data.InputCost{{Bytes: 2e9, Movable: true, Nodes: map[string]bool{"a": true}}}}
				c.output = &candidateOutput{reason: "continuation", home: &data.OutputHome{RunID: "run", NodeID: "a"}, landing: &landingView{reason: "move", state: data.LandingPacking, fromRun: "run", node: "b", bytes: 1e9, created: stamp}}
				return c
			},
			expect: func(m *planModel) time.Time {
				return stamp.Add(m.transferTime(1e9, "a", "b") + m.transferTime(2e9, "a", "b"))
			}},
	} {
		m := newModel()
		p := newPlanner(m, false)
		c := tc.c()
		c.execution.ID = "exe_landing"
		if _, waits := p.planOutput(c, ranks, [][]planExecutor{{{nodeID: "b"}}}); !waits {
			t.Fatalf("%s: does not wait for its landing", tc.name)
		}
		h := p.holds[len(p.holds)-1]
		if want := tc.expect(m); h.by != "exe_landing" || !h.from.Equal(want) {
			t.Fatalf("%s: held from %s after now, want %s", tc.name, h.from.Sub(stamp), want.Sub(stamp))
		}
	}
}

func TestALandingIsHeldFromWhenItsTransferBeganOrCanBegin(t *testing.T) {
	stamp := time.Now().UTC()
	known := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	ranks := []planRank{{demand: planDemand{gpus: []gpuDemand{{count: 1, policy: conflictPolicy{External: "wait", Unattributed: "wait", Stale: "wait"}}}}}}
	newModel := func() *planModel {
		return &planModel{stamp: stamp, perf: &nodePerf{Links: map[[2]string]float64{plan.LinkKey("a", "b"): 1e6}},
			gpus:      map[string][]planGPU{"b": {{id: "GPU-B", nodeID: "b", device: "GPU-B", fresh: true, total: known(24 * gib), free: known(24 * gib)}}},
			devices:   map[string]*planDevice{"GPU-B": {}},
			leases:    map[string]*planLease{},
			executors: []planExecutor{{id: "exa", nodeID: "a"}, {id: "exb", nodeID: "b"}},
			landable:  map[string]bool{"b": true},
		}
	}
	moving := func(state string, created, bringing time.Time) *planCandidate {
		c := &planCandidate{endsIn: time.Hour}
		c.output = &candidateOutput{reason: "continuation", home: &data.OutputHome{RunID: "run", NodeID: "a", ExecutorID: "exa"}, sized: true,
			landing: &landingView{reason: "move", state: state, fromRun: "run", node: "b", source: "a", bytes: 1e9, created: created, bringing: bringing}}
		return c
	}
	for _, tc := range []struct {
		name   string
		c      func() *planCandidate
		expect func(m *planModel) (time.Time, bool)
	}{
		{name: "a landing packed only now after waiting 25 minutes",
			c: func() *planCandidate { return moving(data.LandingPacking, stamp.Add(-25*time.Minute), time.Time{}) },
			expect: func(m *planModel) (time.Time, bool) {
				return stamp.Add(m.transferTime(1e9, "a", "b")), true
			}},
		{name: "a landing being brought for 5 minutes",
			c: func() *planCandidate {
				return moving(data.LandingBringing, stamp.Add(-30*time.Minute), stamp.Add(-5*time.Minute))
			},
			expect: func(m *planModel) (time.Time, bool) {
				return stamp.Add(-5*time.Minute + m.transferTime(1e9, "a", "b")), true
			}},
		{name: "a landing whose inputs cannot be brought",
			c: func() *planCandidate {
				c := moving(data.LandingPacking, stamp, time.Time{})
				c.nodeFromInputs, c.inputCosts = true, []data.InputCost{{Bytes: 2e9, Nodes: map[string]bool{"a": true}}}
				return c
			},
			expect: func(*planModel) (time.Time, bool) { return time.Time{}, false }},
		{name: "a move just chosen whose inputs follow its output",
			c: func() *planCandidate {
				c := &planCandidate{endsIn: 2 * time.Hour, submitted: stamp, nodeFromInputs: true, inputCosts: []data.InputCost{{Bytes: 2e9, Movable: true, Nodes: map[string]bool{"a": true}}}}
				c.output = &candidateOutput{reason: "continuation", home: &data.OutputHome{RunID: "run", NodeID: "a", ExecutorID: "exa", Bytes: 1e9}, sized: true}
				return c
			},
			expect: func(m *planModel) (time.Time, bool) {
				return stamp.Add(m.transferTime(1e9, "a", "b") + m.transferTime(2e9, "a", "b")), true
			}},
	} {
		m := newModel()
		p := newPlanner(m, false)
		c := tc.c()
		c.execution.ID = "exe_landing"
		placement, waits := p.planOutput(c, ranks, [][]planExecutor{{{id: "exb", nodeID: "b"}}})
		if !waits || placement.wait.reason != "output_moving" {
			t.Fatalf("%s: placement %+v waits %v", tc.name, placement, waits)
		}
		want, held := tc.expect(m)
		if !held {
			if len(p.holds) != 0 {
				t.Fatalf("%s: held %+v", tc.name, p.holds)
			}
			continue
		}
		if len(p.holds) != 1 || p.holds[0].by != "exe_landing" || !p.holds[0].from.Equal(want) {
			t.Fatalf("%s: holds %+v, want one from %s after now", tc.name, p.holds, want.Sub(stamp))
		}
	}
}

func TestAContinuationIsNotMovedWithinTheHourToAnyNodeItsMovesFailedTo(t *testing.T) {
	store, runID := suspendedBehindHog(t)
	ctx := context.Background()
	sizeOutput(t, store, runID, 1<<30)
	if err := store.UpsertNode(ctx, Node{ID: "node3", Name: "node3", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "exec3", NodeID: "node3", Kind: "local", Attributes: json.RawMessage(`{"environment":"wsl2","pack_addr":"192.0.2.3:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "node3", "/")
	if err := store.UpsertProvider(ctx, "gpu-provider-3", "node3", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-3", NodeID: "node3", ProviderID: "gpu-provider-3", Kind: "gpu", StableIdentity: "GPU-3", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	spec := storesSpec(
		machine.Store{ID: "a-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "b-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
		machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Node: "node3", Root: "/srv/kairo-store", Filesystem: "/"},
	)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "node2", GPUs: []string{"GPU-1"}}, machine.Node{ID: "node3", GPUs: []string{"GPU-3"}})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	plan := func() {
		t.Helper()
		observeGPU(t, store, "gpu-1")
		observeGPU(t, store, "gpu-3")
		if got := reserveOn(t, store, "exec2"); got != nil {
			t.Fatalf("launched %s", got.Execution.ID)
		}
	}
	plan()
	continuation := continuationOf(t, store)
	fail := func() string {
		t.Helper()
		state, node, _, _ := landingState(t, store, continuation)
		if state != data.LandingPacking {
			t.Fatalf("landing %s %s", state, node)
		}
		if _, err := store.testExec(`UPDATE output_landings SET created_at=$2 WHERE execution_id=$1`, continuation, time.Now().UTC().Add(-3*time.Hour).Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
		if err := store.ReconcileOutputLandings(ctx); err != nil {
			t.Fatal(err)
		}
		if state, _, _, _ := landingState(t, store, continuation); state != data.LandingFailed {
			t.Fatalf("a move not brought within its deadline is %s", state)
		}
		return node
	}
	first := fail()
	plan()
	second := fail()
	if second == first {
		t.Fatalf("moved again to %s, which its move failed to", first)
	}
	plan()
	if state, node, _, _ := landingState(t, store, continuation); state != data.LandingFailed || node != second {
		t.Fatalf("moved again within the hour after moves to %s and %s failed: %s %s", first, second, state, node)
	}
	if _, detail := waitOf(t, store, continuation); !strings.Contains(detail, first+": bringing its output there failed") || !strings.Contains(detail, second+": bringing its output there failed") {
		t.Fatalf("the wait does not say both moves failed: %s", detail)
	}
	if _, err := store.testExec(`UPDATE output_landings SET failed_nodes=jsonb_build_object($2::text,$3::text,$4::text,$3::text) WHERE execution_id=$1`,
		continuation, first, time.Now().UTC().Add(-61*time.Minute).Format(time.RFC3339Nano), second); err != nil {
		t.Fatal(err)
	}
	plan()
	if state, _, _, _ := landingState(t, store, continuation); state != data.LandingPacking {
		t.Fatalf("an hour after both moves failed: landing %s", state)
	}
	fail()
	var kept string
	if err := store.db.QueryRow(`SELECT failed_nodes::text FROM output_landings WHERE execution_id=$1`, continuation).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	var failed map[string]string
	if err := json.Unmarshal([]byte(kept), &failed); err != nil || len(failed) != 1 {
		t.Fatalf("failures over an hour old kept with a new one: %s %v", kept, err)
	}
}

func TestACheckpointLandingIsReckonedFromWhereItsOutputIs(t *testing.T) {
	store, rerun, output := checkpointRerun(t, true)
	ctx := context.Background()
	if _, err := store.testExec(`UPDATE run_outputs SET bytes=$2 WHERE run_id=(SELECT source_id FROM data_objects WHERE id=$1)`, output, int64(5<<30)); err != nil {
		t.Fatal(err)
	}
	load := func() *landingView {
		t.Helper()
		tx, err := store.beginRead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		c := &planCandidate{}
		c.execution.ID = rerun
		if err := loadCandidateOutputs(ctx, tx, &planModel{stamp: time.Now().UTC()}, []*planCandidate{c}, []string{rerun}); err != nil {
			t.Fatal(err)
		}
		if c.output == nil || c.output.landing == nil {
			t.Fatalf("no landing loaded for %s: %+v", rerun, c.output)
		}
		return c.output.landing
	}
	if l := load(); l.state != data.LandingWaiting || l.source != "node" || l.bytes != 5<<30 {
		t.Fatalf("a waiting landing, before its source is chosen: from %q, %d bytes, %s", l.source, l.bytes, l.state)
	}
	if _, err := store.testExec(`UPDATE output_landings SET source_node_id='node2',bytes=$2 WHERE execution_id=$1`, rerun, int64(3<<30)); err != nil {
		t.Fatal(err)
	}
	if l := load(); l.source != "node2" || l.bytes != 3<<30 {
		t.Fatalf("a landing whose source is chosen: from %q, %d bytes", l.source, l.bytes)
	}
}

func TestALandingTimeThatCannotBeReadCountsAsNow(t *testing.T) {
	now := time.Now().UTC()
	for _, s := range []string{"", "not a time", "0001-01-01T00:00:00Z"} {
		if got := instantOr(s, now); !got.Equal(now) {
			t.Fatalf("%q read as %v", s, got)
		}
		l := &landingView{state: data.LandingFailed, node: "b", failed: map[string]time.Time{"b": instantOr(s, now)}}
		if !l.failedTo(now.Add(59 * time.Minute))["b"] {
			t.Fatalf("a failure at %q is not counted as fresh", s)
		}
	}
}

func TestALandingBesideWorkWhoseRAMIsNotKnownYetHoldsTheGPUItTakesOnceThatSettles(t *testing.T) {
	stamp := time.Now().UTC()
	known := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	ranks := []planRank{{demand: planDemand{gpus: []gpuDemand{{count: 1, policy: conflictPolicy{External: "wait", Unattributed: "wait", Stale: "wait"}}}}}}
	m := &planModel{stamp: stamp, policy: SchedulingPolicy{RAMSettle: 10 * time.Minute},
		gpus: map[string][]planGPU{"b": {
			{id: "GPU-B0", nodeID: "b", device: "GPU-B0", fresh: true, total: known(24 * gib), free: known(gib)},
			{id: "GPU-B1", nodeID: "b", device: "GPU-B1", fresh: true, total: known(24 * gib), free: known(24 * gib)},
		}},
		devices: map[string]*planDevice{"GPU-B0": {lease: "lease-train"}, "GPU-B1": {}},
		leases: map[string]*planLease{"lease-train": {id: "lease-train", nodeID: "b", devices: []string{"GPU-B0"}, ramUnknown: true, ramMeasured: true,
			attemptStarted: stamp.Add(-3 * time.Minute).Format(time.RFC3339Nano)}},
		leaseIDs:    []string{"lease-train"},
		leaseEnds:   map[string]time.Time{"lease-train": stamp.Add(5 * time.Hour)},
		speculating: map[string][]string{"b": {"lease-train"}},
		executors:   []planExecutor{{id: "exb", nodeID: "b"}},
	}
	p := newPlanner(m, false)
	c := &planCandidate{endsIn: time.Hour}
	c.execution.ID = "exe_landing"
	p.holdForLanding(c, ranks, &landingView{node: "b"}, stamp.Add(2*time.Minute))
	if len(p.holds) != 1 || !p.holds[0].from.Equal(stamp.Add(7*time.Minute)) || len(p.holds[0].fit.devices) != 1 || p.holds[0].fit.devices[0] != "GPU-B1" {
		t.Fatalf("holds %+v, want GPU-B1 from 7 min after now", p.holds)
	}
}
