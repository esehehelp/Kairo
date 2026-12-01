package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

// planCluster is a test installation: nodes with an executor each (labels
// site=<node>, pool=all), CPU, RAM, a "/" filesystem and GPUs.
type planCluster struct {
	t     testing.TB
	store *Store
	ctx   context.Context
}

func TestPlannerOrdersEqualRequestsBySubmissionTime(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 2000, 8, 100)
	first := c.submit(planSpec("first", "p", 0, 1000, 1))
	second := c.submit(planSpec("second", "p", 0, 1000, 1))
	if _, err := c.store.testExec(`UPDATE execution_requests SET submitted_at=CASE WHEN id=$1 THEN '2026-11-19T12:00:00Z'
		ELSE '2026-11-19T12:00:00.5Z' END WHERE id IN($1,$2)`, first.ID, second.ID); err != nil {
		t.Fatal(err)
	}
	if got := c.reserve("exec-a"); got == nil || got.Execution.ID != first.ID {
		t.Fatalf("reserved %+v, want %s", got, first.ID)
	}
}

func newPlanCluster(t *testing.T) *planCluster {
	return &planCluster{t: t, store: openCoordinationStore(t), ctx: context.Background()}
}

const gib = int64(1 << 30)

func (c *planCluster) node(id string, gpus int, cpuMillis, ramGiB, diskGiB int64) {
	c.t.Helper()
	s := c.store
	if err := s.UpsertNode(c.ctx, Node{ID: id, Name: id, OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		c.t.Fatal(err)
	}
	if err := s.UpsertExecutor(c.ctx, Executor{ID: "exec-" + id, NodeID: id, Kind: "linux", Attributes: json.RawMessage(`{"site":"` + id + `","pool":"all"}`), Enabled: true}); err != nil {
		c.t.Fatal(err)
	}
	if err := s.UpsertProvider(c.ctx, id+"-host", id, "host", nil); err != nil {
		c.t.Fatal(err)
	}
	add := func(resourceID, kind, identity string) {
		if err := s.UpsertResourceInstance(c.ctx, ResourceInstance{ID: resourceID, NodeID: id, ProviderID: id + "-host", Kind: kind, StableIdentity: identity, Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
			c.t.Fatal(err)
		}
	}
	add(id+"-cpu", "cpu", "logical-cpu")
	c.observe(id+"-cpu", cpuMillis, cpuMillis)
	add(id+"-ram", "ram", "physical-memory")
	c.observe(id+"-ram", ramGiB*gib, ramGiB*gib)
	add(id+"-disk", "disk", "/")
	c.observe(id+"-disk", diskGiB*gib, diskGiB*gib)
	for i := 0; i < gpus; i++ {
		uuid := fmt.Sprintf("GPU-%s-%d", id, i)
		add("gpu-"+uuid, "gpu", uuid)
		declareTestGPU(c.t, s, uuid, id)
		c.observe("gpu-"+uuid, 24*gib, 23*gib)
	}
}

func (c *planCluster) observe(resourceID string, total, free int64) {
	c.t.Helper()
	time.Sleep(2 * time.Millisecond) // (newer than the last coordination transition)
	stamp := time.Now().UTC()
	if err := c.store.RecordObservation(c.ctx, Observation{ResourceID: resourceID, ObservedAt: stamp.Format(time.RFC3339Nano), ValidUntil: stamp.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		c.t.Fatal(err)
	}
}

func planSpec(name, project string, gpus int, cpuMillis, ramGiB int64) ExecutionSpec {
	spec := ExecutionSpec{
		ClientRequestID:  name,
		Scope:            ScopePath{Project: project, Queue: "q", Task: name},
		Argv:             []string{"run", name},
		CWD:              "/work",
		ExecutorSelector: json.RawMessage(`{"labels":{"pool":"all"}}`),
		Checkpointable:   true,
		Preemptible:      true,
		Capacity:         CapacityRequest{CPUMillis: cpuMillis, RAMBytes: ramGiB * gib, Strength: "admitted"},
	}
	if gpus > 0 {
		spec.Exclusive = []ExclusiveRequest{{Kind: "gpu", Count: gpus, SameNode: true, OnExternalClaim: "wait", OnUnattributedActivity: "wait", OnStaleObservation: "wait"}}
	}
	return spec
}

func (c *planCluster) submit(spec ExecutionSpec) ExecutionRequest {
	c.t.Helper()
	execution, _, err := c.store.SubmitExecution(c.ctx, spec)
	if err != nil {
		c.t.Fatal(err)
	}
	return execution
}

func (c *planCluster) reserve(executorID string) *Reservation {
	c.t.Helper()
	reservation, err := c.store.ReserveNext(c.ctx, executorID)
	if err != nil {
		c.t.Fatal(err)
	}
	return reservation
}

// start reserves the next execution on executorID and runs it.
func (c *planCluster) start(executorID string) *Launch {
	c.t.Helper()
	reservation := c.reserve(executorID)
	if reservation == nil {
		c.t.Fatalf("nothing to reserve on %s", executorID)
	}
	if err := c.store.MarkLeasePrepared(c.ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		c.t.Fatal(err)
	}
	launch, err := c.store.AuthorizeLaunch(c.ctx, reservation)
	if err != nil {
		c.t.Fatal(err)
	}
	if err = c.store.ActivateLaunch(c.ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 4000, "proc:4000:starttime:"+launch.Attempt.ID); err != nil {
		c.t.Fatal(err)
	}
	return launch
}

func (c *planCluster) wait(executionID string) AdmissionWait {
	c.t.Helper()
	waits, err := c.store.AdmissionWaits(c.ctx, []string{executionID})
	if err != nil {
		c.t.Fatal(err)
	}
	return waits[executionID]
}

func (c *planCluster) expectReserved(executorID string, want ExecutionRequest) *Reservation {
	c.t.Helper()
	got := c.reserve(executorID)
	if got == nil || got.Execution.ID != want.ID {
		c.t.Fatalf("%s reserved %+v, want %s", executorID, got, want.ClientRequestID)
	}
	return got
}

// An execution that fits nowhere holds what it can use where it is going;
// later executions run on the rest (backfill) but not on what it holds.
func TestPlannerBackfillsAroundAHeldBlockedExecution(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	c.submit(planSpec("running", "p1", 1, 2000, 8))
	c.start("exec-a")
	big := c.submit(planSpec("big", "p2", 2, 4000, 8))
	small := c.submit(planSpec("small", "p3", 1, 1000, 1))
	cpu := c.submit(planSpec("cpu", "p3", 0, 4000, 8))
	c.expectReserved("exec-a", cpu)
	if w := c.wait(big.ID); w.Reason != "gpu_leased" || !strings.Contains(w.Message, "p1/running") {
		t.Fatalf("big waits for %+v", w)
	}
	if w := c.wait(small.ID); w.Reason != "held_for_earlier" {
		t.Fatalf("small took or waits for %+v", w)
	}
	// big's CPU stays held: a job that would take it waits.
	greedy := c.submit(planSpec("greedy", "p3", 0, 10000, 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into big's hold", r.Execution.ClientRequestID)
	}
	if w := c.wait(greedy.ID); w.Reason != "insufficient_cpu" {
		t.Fatalf("greedy waits for %+v", w)
	}
}

// Nothing is held for an execution stopped by what does not end by itself.
func TestPlannerHoldsNothingForAForeignGPUProcess(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	if err := c.store.ObserveClaim(c.ctx, ExternalClaim{ID: "foreign", ResourceID: "gpu-GPU-a-0", ClaimKind: "external_process"}); err != nil {
		t.Fatal(err)
	}
	big := c.submit(planSpec("big", "p1", 2, 1000, 1))
	small := c.submit(planSpec("small", "p2", 1, 1000, 1))
	r := c.expectReserved("exec-a", small)
	if len(r.Resources) != 1 || r.Resources[0].ID != "gpu-GPU-a-1" {
		t.Fatalf("small got %+v", r.Resources)
	}
	if w := c.wait(big.ID); w.Reason != "external_claim" {
		t.Fatalf("big waits for %+v", w)
	}
}

// CPU work goes to a node without free GPUs, whichever executor polls.
func TestPlannerKeepsCPUWorkOffGPUNodes(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.node("b", 0, 16000, 64, 500)
	cpu := c.submit(planSpec("cpu", "p1", 0, 2000, 4))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("the GPU node reserved %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(cpu.ID); w.Reason != "awaiting_executor" || !strings.Contains(w.Message, "exec-b") {
		t.Fatalf("cpu waits for %+v", w)
	}
	c.expectReserved("exec-b", cpu)
}

// An executor that stopped polling gets no placements.
func TestPlannerSkipsAnExecutorThatStoppedPolling(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.node("b", 1, 16000, 64, 500)
	if _, err := c.store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE id='exec-a'`, time.Now().UTC().Add(-10*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	cpu := c.submit(planSpec("cpu", "p1", 0, 2000, 4))
	c.expectReserved("exec-b", cpu)
}

// persistent makes spec a persistent task's execution (Persistent@v1): not
// checkpointable, killed for room.
func persistent(spec ExecutionSpec) ExecutionSpec {
	spec.Persistent, spec.Checkpointable, spec.Preemptible = true, false, false
	return spec
}

// Of finite work submitted together the shortest goes first (the order that
// makes the sum of completion times least), whoever submitted it; work that
// has waited as long as it runs goes before work submitted after.
func TestPlannerRunsTheShortestFirstUntilTheLongestIsDue(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(planSpec("long-1", "p1", 0, 1000, 1), 5*time.Hour)
	c.ran(planSpec("short-1", "p2", 0, 1000, 1), 10*time.Minute)
	long := c.submit(planSpec("long-2", "p1", 1, 1000, 1))
	short := c.submit(planSpec("short-2", "p2", 1, 1000, 1))
	c.expectReserved("exec-a", short)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s too", r.Execution.ClientRequestID)
	}
	if w := c.wait(long.ID); w.Reason != "gpu_leased" {
		t.Fatalf("long waits for %+v", w)
	}

	c = newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(planSpec("long-1", "p1", 0, 1000, 1), 5*time.Hour)
	c.ran(planSpec("short-1", "p2", 0, 1000, 1), 10*time.Minute)
	long = c.submit(planSpec("long-2", "p1", 1, 1000, 1))
	if _, err := c.store.testExec(`UPDATE execution_requests SET submitted_at=$1 WHERE id=$2`, time.Now().UTC().Add(-6*time.Hour).Format(time.RFC3339Nano), long.ID); err != nil {
		t.Fatal(err)
	}
	c.submit(planSpec("short-2", "p2", 1, 1000, 1))
	c.expectReserved("exec-a", long)
}

// Finite work goes before the hardware bench, and both before persistent
// work, whenever each was submitted.
func TestPlannerPutsTheBenchAndPersistentWorkLast(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	serve := c.submit(persistent(planSpec("serve", "infer", 1, 1000, 1)))
	bench := planSpec("bench", "kairo", 1, 1000, 1)
	bench.Scope = ScopePath{Project: BenchProject, Queue: BenchQueue, Task: "bnc_1"}
	benchRun := c.submit(bench)
	train := c.submit(planSpec("train", "p1", 1, 1000, 1))
	c.expectReserved("exec-a", train)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s too", r.Execution.ClientRequestID)
	}
	for _, e := range []ExecutionRequest{serve, benchRun} {
		if w := c.wait(e.ID); w.Reason != "gpu_leased" {
			t.Fatalf("%s waits for %+v", e.ClientRequestID, w)
		}
	}
}

// A persistent execution starts on what is free now, what is held for
// finite work expected to start later included (issue #57, 2026-12-01: a
// chat server waited 44 h behind a training's next run): that work still
// starts when it can, the persistent one counting none of its CPU, and
// finite work still waits behind the hold.
func TestPlannerStartsPersistentWorkOnWhatIsHeldForLater(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.submit(planSpec("running", "p1", 0, 10000, 8))
	running := c.start("exec-a")
	// big fits once running ends: it holds the 6 cores left meanwhile.
	big := c.submit(planSpec("big", "p2", 0, 12000, 8))
	serve := c.submit(persistent(planSpec("serve", "p3", 0, 4000, 8)))
	c.expectReserved("exec-a", serve)
	if w := c.wait(big.ID); w.Reason != "insufficient_cpu" {
		t.Fatalf("big waits for %+v", w)
	}
	greedy := c.submit(planSpec("greedy", "p4", 0, 4000, 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into big's hold", r.Execution.ClientRequestID)
	}
	if w := c.wait(greedy.ID); w.Reason != "insufficient_cpu" {
		t.Fatalf("greedy waits for %+v", w)
	}
	epoch := running.Lease.CoordinationEpoch
	if err := c.store.RecordTerminal(c.ctx, running.Attempt.ID, running.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	if err := c.store.FinalizeQuiescence(c.ctx, running.Attempt.ID, running.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", big)
}

// A lease's RAM is counted once: the part its attempt already uses is in
// the observed free memory, not also in the reservations.
func TestPlannerCountsUsedRAMOnce(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.submit(planSpec("resident", "p1", 0, 1000, 20))
	running := c.start("exec-a")
	c.observe("a-ram", 64*gib, 40*gib) // 20 GiB of it, 4 GiB of the system
	next := c.submit(planSpec("next", "p2", 0, 1000, 30))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s without knowing what resident uses", r.Execution.ClientRequestID)
	}
	if w := c.wait(next.ID); w.Reason != "insufficient_ram" {
		t.Fatalf("next waits for %+v", w)
	}
	used := 20 * gib
	if err := c.store.RecordAttemptUsage(c.ctx, running.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", next)
}

// What its owner keeps free of a node's RAM (the floor its provider reports
// with the RAM) is not counted as free: work that would take the node under
// it waits, saying so, instead of being placed and suspended at once for
// its owner; work that leaves it is placed.
func TestPlannerLeavesTheOwnersRAMFloorFree(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	time.Sleep(2 * time.Millisecond)
	stamp := time.Now().UTC()
	total, free := 64*gib, 5*gib
	if err := c.store.RecordObservation(c.ctx, Observation{ResourceID: "a-ram", ObservedAt: stamp.Format(time.RFC3339Nano), ValidUntil: stamp.Add(time.Minute).Format(time.RFC3339Nano),
		TotalBytes: &total, FreeBytes: &free, Evidence: json.RawMessage(`{"floor_bytes":3221225472}`)}); err != nil {
		t.Fatal(err)
	}
	big := c.submit(planSpec("big", "p1", 0, 1000, 3))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s under its owner's floor", r.Execution.ClientRequestID)
	}
	if w := c.wait(big.ID); w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "2.0 GiB free (3.0 GiB kept free on the node)") {
		t.Fatalf("big waits for %+v", w)
	}
	small := c.submit(planSpec("small", "p2", 0, 1000, 1))
	c.expectReserved("exec-a", small)
}

// Room is not for GPUs alone: RAM a persistent execution holds is a finite
// one's, killed for it.
func TestPlannerKillsPersistentWorkForRAM(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.submit(persistent(planSpec("victim", "p1", 0, 2000, 50)))
	victim := c.start("exec-a")
	waiter := c.submit(planSpec("waiter", "p2", 0, 2000, 30))
	asked, err := c.store.EnsureRoom(c.ctx, "exec-a")
	if err != nil || len(asked) != 1 || asked[0] != victim.Attempt.ID {
		t.Fatalf("room: %v %v", asked, err)
	}
	if again, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(again) != 1 || again[0] != asked[0] {
		t.Fatalf("second call: %v %v", again, err)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s before the kill", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiter.ID); w.Reason != "insufficient_ram" {
		t.Fatalf("waiter waits for %+v", w)
	}
}

// A finite execution behind one that cannot run anywhere makes room too.
func TestPlannerMakesRoomBehindWorkThatFitsNowhere(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.submit(persistent(planSpec("victim", "p1", 1, 1000, 1)))
	c.start("exec-a")
	c.submit(planSpec("huge", "p2", 2, 1000, 1)) // no node has two GPUs
	c.submit(planSpec("middle", "p3", 1, 1000, 1))
	asked, err := c.store.EnsureRoom(c.ctx, "exec-a")
	if err != nil || len(asked) != 1 {
		t.Fatalf("room: %v %v", asked, err)
	}
}

// A waiting execution that killing what it may would not make room for (the
// GPU's lease would go, but RAM finite work holds would still be short)
// kills nothing and says it waits for that RAM, not for the GPU.
func TestPlannerSaysWhatStoppingWouldLeaveShort(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.submit(persistent(planSpec("serve", "p1", 1, 1000, 4)))
	c.start("exec-a")
	collect := planSpec("collect", "p3", 0, 1000, 40)
	collect.Preemptible = false
	c.submit(collect)
	c.start("exec-a")
	bench := planSpec("bench", "p2", 1, 1000, 28)
	bench.Checkpointable, bench.Preemptible = false, false
	waiter := c.submit(bench)
	asked, err := c.store.EnsureRoom(c.ctx, "exec-a")
	if err != nil || len(asked) != 0 {
		t.Fatalf("room: %v %v", asked, err)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	w := c.wait(waiter.ID)
	if w.Reason != "insufficient_ram" ||
		!strings.HasPrefix(w.Message, "a: 28.0 GiB ram needed, 24.0 GiB free even without p1/serve (persistent), so none is stopped for it; and a: 1 GPU(s) needed, 0 usable; leased by p1/serve (persistent)") {
		t.Fatalf("waits for %+v", w)
	}
}

// A node with a filesystem under the watermark admits nothing, and says so.
func TestPlannerStopsAdmissionUnderTheDiskWatermark(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 100)
	c.observe("a-disk", 100*gib, 3*gib)
	job := c.submit(planSpec("job", "p1", 0, 1000, 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on a full disk", r.Execution.ClientRequestID)
	}
	if w := c.wait(job.ID); w.Reason != "disk_low_watermark" || !strings.Contains(w.Message, "/ has 3.0 GiB free") {
		t.Fatalf("job waits for %+v", w)
	}
	var alerts, events int
	_ = c.store.db.QueryRow(`SELECT COUNT(*) FROM node_alerts WHERE node_id='a'`).Scan(&alerts)
	_ = c.store.db.QueryRow(`SELECT COUNT(*) FROM coordination_events WHERE event_type='disk_low_watermark'`).Scan(&events)
	if alerts != 1 || events != 1 {
		t.Fatalf("alerts=%d events=%d", alerts, events)
	}
	c.observe("a-disk", 100*gib, 50*gib)
	c.expectReserved("exec-a", job)
	// Nothing waits now: a poll right after a whole pass plans nothing (and
	// leaves the alert); the next whole pass, idlePassInterval later, clears it.
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("unexpected %+v", r)
	}
	_ = c.store.db.QueryRow(`SELECT COUNT(*) FROM node_alerts WHERE node_id='a'`).Scan(&alerts)
	if alerts != 1 {
		t.Fatalf("an idle poll ran a pass: alerts=%d", alerts)
	}
	c.store.lastPass.Add(-int64(idlePassInterval))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("unexpected %+v", r)
	}
	_ = c.store.db.QueryRow(`SELECT COUNT(*) FROM node_alerts WHERE node_id='a'`).Scan(&alerts)
	if alerts != 0 {
		t.Fatalf("alert not cleared: %d", alerts)
	}
}

// An execution no live executor can run says so.
func TestPlannerRecordsThatNoExecutorMatches(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	spec := planSpec("orphan", "p1", 0, 1000, 1)
	spec.ExecutorSelector = json.RawMessage(`{"labels":{"site":"nowhere"}}`)
	orphan := c.submit(spec)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("unexpected %+v", r)
	}
	if w := c.wait(orphan.ID); w.Reason != "no_executor" {
		t.Fatalf("orphan waits for %+v", w)
	}
}

// A finite execution that declared cpu_millis_min lends the rest of its CPU
// to finite executions: they run beside it, slowing it down, instead of
// waiting.
func TestPlannerRunsSmallWorkBesideAnElasticExecution(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	serving := planSpec("serving", "infer", 0, 16000, 20)
	serving.Capacity.CPUMillisMin = 4000
	c.submit(serving)
	c.start("exec-a")
	eval := c.submit(planSpec("eval", "neo", 0, 4000, 8))
	if commands, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(commands) != 0 {
		t.Fatalf("preempted for CPU: %v %v", commands, err)
	}
	c.expectReserved("exec-a", eval)
	// It never goes under its minimum: 16000 - 12000 lent = 4000 kept.
	c.submit(planSpec("more", "neo", 0, 8000, 1))
	c.start("exec-a")
	tooMuch := c.submit(planSpec("too-much", "neo", 0, 1000, 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("borrowed under the minimum: %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(tooMuch.ID); w.Reason != "insufficient_cpu" {
		t.Fatalf("too-much waits for %+v", w)
	}
}

// A finite execution lends nothing to persistent ones; a persistent one's
// CPU is the finite executions' (its cpu_millis_min part the persistent
// ones').
func TestPlannerLendsCPUToFiniteWork(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	finite := planSpec("finite", "p1", 0, 16000, 1)
	finite.Capacity.CPUMillisMin = 4000
	c.submit(finite)
	c.start("exec-a")
	c.submit(persistent(planSpec("serve", "p2", 0, 4000, 1)))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("a persistent execution borrowed: %s", r.Execution.ClientRequestID)
	}

	c = newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	serve := persistent(planSpec("serve", "p1", 0, 16000, 1))
	serve.Capacity.CPUMillisMin = 4000
	c.submit(serve)
	c.start("exec-a")
	other := c.submit(persistent(planSpec("other", "p2", 0, 12000, 1)))
	c.expectReserved("exec-a", other) // its elastic part
	train := c.submit(planSpec("train", "p3", 0, 16000, 1))
	c.expectReserved("exec-a", train) // all of persistent work's CPU
}

// A lease's CPU is counted as what its attempt took at most over its
// executor's last window, with headroom, up to its reservation; all of its
// reservation while that is not known. Its launch says what it reserved
// (its container's weight). Persistent work borrows none of it; a lease
// that declared cpu_millis_min is counted for that whatever it takes (the
// hardware bench keeps a node's CPU so).
func TestPlannerCountsCPUAsTaken(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 8000, 64, 500)
	c.submit(planSpec("synth", "p1", 0, 4000, 1))
	running := c.start("exec-a")
	if running.CPUMillis != 4000 {
		t.Fatalf("launch reserved %d millicores, want 4000", running.CPUMillis)
	}
	ci := c.submit(planSpec("ci", "p2", 0, 6000, 1))
	took := func(millis int64) {
		t.Helper()
		if err := c.store.RecordAttemptUsage(c.ctx, running.Attempt.ID, AttemptUsage{CPUMillis: &millis}); err != nil {
			t.Fatal(err)
		}
	}
	for _, millis := range []int64{-1, 3000} { // not known; taking nearly all of it
		if millis >= 0 {
			took(millis)
		}
		if r := c.reserve("exec-a"); r != nil {
			t.Fatalf("reserved %s while synth may take its reservation", r.Execution.ClientRequestID)
		}
		if w := c.wait(ci.ID); w.Reason != "insufficient_cpu" || !strings.Contains(w.Message, "6.0 CPU needed, 4.0 free") {
			t.Fatalf("ci waits for %+v", w)
		}
	}
	serve := c.submit(persistent(planSpec("serve", "p3", 0, 3000, 1)))
	took(100) // counted 100+25+250
	c.expectReserved("exec-a", ci)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("persistent %s borrowed finite work's CPU", r.Execution.ClientRequestID)
	}
	if w := c.wait(serve.ID); w.Reason != "insufficient_cpu" {
		t.Fatalf("serve waits for %+v", w)
	}

	c = newPlanCluster(t)
	c.node("a", 0, 8000, 64, 500)
	keeps := planSpec("keeps", "p1", 0, 8000, 1)
	keeps.Capacity.CPUMillisMin = 8000
	c.submit(keeps)
	running = c.start("exec-a")
	took(100)
	other := c.submit(planSpec("other", "p2", 0, 1000, 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside work that keeps all its CPU", r.Execution.ClientRequestID)
	}
	if w := c.wait(other.ID); w.Reason != "insufficient_cpu" {
		t.Fatalf("other waits for %+v", w)
	}
}

// Too little CPU is waited for, never a reason to suspend anything.
func TestPlannerNeverPreemptsForCPU(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.submit(planSpec("busy", "p1", 0, 16000, 1))
	c.start("exec-a")
	waiter := c.submit(planSpec("waiter", "p2", 0, 4000, 1))
	if commands, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(commands) != 0 {
		t.Fatalf("preempted for CPU: %v %v", commands, err)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("unexpected %+v", r)
	}
	if w := c.wait(waiter.ID); w.Reason != "insufficient_cpu" {
		t.Fatalf("waiter waits for %+v", w)
	}
}

// A node whose volatile stores are all being moved admits nothing meanwhile,
// and says so (store_moving): an attempt there would get no scratch nor
// output directory, and fail at its launch (pve1's CI checks, 2026-11-29).
// Once the move is done, it admits again.
func TestPlannerPlacesNothingWhereEveryVolatileStoreIsMoving(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 100)
	addTestDisk(t, c.store, "a", "/big")
	before := machine.Store{ID: "a-vol", Class: machine.StoreVolatile, Node: "a", Root: "/srv/kairo-store", Filesystem: "/"}
	moving := before
	moving.Root, moving.Filesystem, moving.MovedFrom = "/big/kairo/store", "/big", "/srv/kairo-store"
	declare := func(s machine.Store) {
		t.Helper()
		if _, err := c.store.ApplyMachines(c.ctx, machine.Spec{Nodes: []machine.Node{{ID: "a"}}, Stores: []machine.Store{s}}, false); err != nil {
			t.Fatal(err)
		}
	}
	declare(before)
	declare(moving)
	job := c.submit(planSpec("job", "p1", 0, 1000, 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on a node whose store is being moved", r.Execution.ClientRequestID)
	}
	if w := c.wait(job.ID); w.Reason != "store_moving" || !strings.Contains(w.Message, "a-vol from /srv/kairo-store to /big/kairo/store") {
		t.Fatalf("job waits for %+v", w)
	}
	// its executor reports the move done
	if err := c.store.RecordStoreObservation(c.ctx, data.StoreObservation{StoreID: "a-vol", ExecutorID: "exec-a", Root: "/big/kairo/store", Usable: true, MovedFrom: "/srv/kairo-store"}); err != nil {
		t.Fatal(err)
	}
	if r := c.reserve("exec-a"); r == nil {
		t.Fatalf("nothing reserved once the move is done: %+v", c.wait(job.ID))
	}
}

// A host port an execution's container publishes is its node's (issue #56):
// another execution publishing it waits while the first holds its lease
// (port_in_use), and goes to another node if it may; one publishing ports
// needs an image (a container publishes them).
func TestAPublishedHostPortIsTheNodes(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 100)
	c.node("b", 0, 16000, 64, 100)
	for _, id := range []string{"a", "b"} {
		if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-" + id, NodeID: id, Kind: "linux", Attributes: json.RawMessage(`{"site":"` + id + `","pool":"all","runtime":"incus"}`), Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	service := func(name, node string) ExecutionSpec {
		spec := planSpec(name, "p1", 0, 1000, 1)
		spec.Image, spec.Ports = testImagePin, []Port{{Container: 8080, Host: 8180}}
		if node != "" {
			spec.ExecutorSelector = json.RawMessage(`{"labels":{"pool":"all"},"node":"` + node + `"}`)
		}
		return spec
	}
	first := c.submit(service("first", "a"))
	if r := c.reserve("exec-a"); r == nil || r.Execution.ID != first.ID {
		t.Fatalf("first reserved %+v", r)
	}
	second := c.submit(service("second", "a"))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on a host port in use", r.Execution.ClientRequestID)
	}
	if w := c.wait(second.ID); w.Reason != "port_in_use" || !strings.Contains(w.Message, "host port 8180") {
		t.Fatalf("second waits for %+v", w)
	}
	third := c.submit(service("third", ""))
	if r := c.reserve("exec-b"); r == nil || r.Execution.ID != third.ID {
		t.Fatalf("third reserved %+v (another node's port is free)", r)
	}
	bare := planSpec("bare", "p1", 0, 1000, 1)
	bare.Ports = []Port{{Container: 8080}}
	if _, _, err := c.store.SubmitExecution(c.ctx, bare); err == nil || !strings.Contains(err.Error(), "give the execution an image") {
		t.Fatalf("ports with no image: %v", err)
	}
	twice := service("twice", "")
	twice.Ports = append(twice.Ports, Port{Container: 9090, Host: 8180})
	if _, _, err := c.store.SubmitExecution(c.ctx, twice); err == nil || !strings.Contains(err.Error(), "published twice") {
		t.Fatalf("a host port twice: %v", err)
	}
}
