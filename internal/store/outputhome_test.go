package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"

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
