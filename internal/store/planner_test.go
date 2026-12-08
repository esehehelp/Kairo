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

type planCluster struct {
	t     testing.TB
	store *Store
	ctx   context.Context
}

func TestPlannerOrdersEqualRequestsBySubmissionTime(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 2000, 8, 100)
	first := c.submit(planSpec("first", "p", 0))
	second := c.submit(planSpec("second", "p", 0))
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
	time.Sleep(2 * time.Millisecond)
	stamp := time.Now().UTC()
	if err := c.store.RecordObservation(c.ctx, Observation{ResourceID: resourceID, ObservedAt: stamp.Format(time.RFC3339Nano), ValidUntil: stamp.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		c.t.Fatal(err)
	}
}

func planSpec(name, project string, gpus int) ExecutionSpec {
	spec := ExecutionSpec{
		ClientRequestID:  name,
		Scope:            ScopePath{Project: project, Queue: "q", Task: name},
		Argv:             []string{"run", name},
		CWD:              "/work",
		ExecutorSelector: json.RawMessage(`{"labels":{"pool":"all"}}`),
		Checkpointable:   true,
		Preemptible:      true,
		Capacity:         CapacityRequest{Strength: "admitted"},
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

func TestPlannerHoldsNothingForAForeignGPUProcess(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	if err := c.store.ObserveClaim(c.ctx, ExternalClaim{ID: "foreign", ResourceID: "gpu-GPU-a-0", ClaimKind: "external_process"}); err != nil {
		t.Fatal(err)
	}
	big := c.submit(planSpec("big", "p1", 2))
	small := c.submit(planSpec("small", "p2", 1))
	r := c.expectReserved("exec-a", small)
	if len(r.Resources) != 1 || r.Resources[0].ID != "gpu-GPU-a-1" {
		t.Fatalf("small got %+v", r.Resources)
	}
	if w := c.wait(big.ID); w.Reason != "external_claim" {
		t.Fatalf("big waits for %+v", w)
	}
}

func TestPlannerKeepsCPUWorkOffGPUNodes(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.node("b", 0, 16000, 64, 500)
	cpu := c.submit(planSpec("cpu", "p1", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("the GPU node reserved %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(cpu.ID); w.Reason != "awaiting_executor" || !strings.Contains(w.Message, "exec-b") {
		t.Fatalf("cpu waits for %+v", w)
	}
	c.expectReserved("exec-b", cpu)
}

func TestPlannerSkipsAnExecutorThatStoppedPolling(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.node("b", 1, 16000, 64, 500)
	if _, err := c.store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE id='exec-a'`, time.Now().UTC().Add(-10*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	cpu := c.submit(planSpec("cpu", "p1", 0))
	c.expectReserved("exec-b", cpu)
}

func persistent(spec ExecutionSpec) ExecutionSpec {
	spec.Persistent, spec.Checkpointable, spec.Preemptible = true, false, false
	return spec
}

func TestPlannerRunsTheShortestFirstUntilTheLongestIsDue(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(planSpec("long-1", "p1", 0), 5*time.Hour)
	c.ran(planSpec("short-1", "p2", 0), 10*time.Minute)
	long := c.submit(planSpec("long-2", "p1", 1))
	short := c.submit(planSpec("short-2", "p2", 1))
	c.expectReserved("exec-a", short)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s too", r.Execution.ClientRequestID)
	}
	if w := c.wait(long.ID); w.Reason != "gpu_leased" {
		t.Fatalf("long waits for %+v", w)
	}

	c = newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(planSpec("long-1", "p1", 0), 5*time.Hour)
	c.ran(planSpec("short-1", "p2", 0), 10*time.Minute)
	long = c.submit(planSpec("long-2", "p1", 1))
	if _, err := c.store.testExec(`UPDATE execution_requests SET submitted_at=$1 WHERE id=$2`, time.Now().UTC().Add(-6*time.Hour).Format(time.RFC3339Nano), long.ID); err != nil {
		t.Fatal(err)
	}
	c.submit(planSpec("short-2", "p2", 1))
	c.expectReserved("exec-a", long)
}

func TestPlannerPutsTheBenchAndPersistentWorkLast(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	serve := c.submit(persistent(planSpec("serve", "infer", 1)))
	bench := planSpec("bench", "kairo", 1)
	bench.Scope = ScopePath{Project: BenchProject, Queue: BenchQueue, Task: "bnc_1"}
	benchRun := c.submit(bench)
	train := c.submit(planSpec("train", "p1", 1))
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

func TestARouterRunsOnCPUHeldForLaterWorkAndIsNotKilledWhenThatWorkStarts(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(planSpec("train-1", "p1", 0), time.Hour)
	c.submit(planSpec("train-2", "p1", 1))
	train := c.start("exec-a")
	rcpred := c.submit(planSpec("rcpred", "neo-ime", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(rcpred.ID); !strings.Contains(w.Message, "expected to start in about") {
		t.Fatalf("rcpred waits for %+v", w)
	}
	router := c.submit(persistent(planSpec("router", "kairo-inference", 0)))
	c.expectReserved("exec-a", router)
	epoch := train.Lease.CoordinationEpoch
	if err := c.store.RecordTerminal(c.ctx, train.Attempt.ID, train.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	c.observe("gpu-GPU-a-0", 24*gib, 23*gib)
	if err := c.store.FinalizeQuiescence(c.ctx, train.Attempt.ID, train.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 0 {
		t.Fatalf("room made for rcpred: %v %v", asked, err)
	}
	c.expectReserved("exec-a", rcpred)
}

func TestPlannerMakesRoomBehindWorkThatFitsNowhere(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.submit(persistent(planSpec("victim", "p1", 1)))
	c.start("exec-a")
	c.submit(planSpec("huge", "p2", 2))
	c.submit(planSpec("middle", "p3", 1))
	asked, err := c.store.EnsureRoom(c.ctx, "exec-a")
	if err != nil || len(asked) != 1 {
		t.Fatalf("room: %v %v", asked, err)
	}
}

func TestPlannerStopsAdmissionUnderTheDiskWatermark(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 100)
	c.observe("a-disk", 100*gib, 3*gib)
	job := c.submit(planSpec("job", "p1", 0))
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

func TestAWaitNamesANodePassedOverForItsFullDisk(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.node("b", 1, 16000, 64, 100)
	c.observe("b-disk", 100*gib, 3*gib)
	c.submit(planSpec("long", "p1", 1))
	c.start("exec-a")
	job := c.submit(planSpec("job", "p2", 1))
	if r := c.reserve("exec-b"); r != nil {
		t.Fatalf("reserved %s on a full disk", r.Execution.ClientRequestID)
	}
	w := c.wait(job.ID)
	if w.Reason != "gpu_leased" || !strings.HasPrefix(w.Message, "a: 1 GPU(s) needed, 0 usable; leased by p1/long") ||
		!strings.Contains(w.Message, "; b is passed over (/ has 3.0 GiB free, under the 5.0 GiB watermark)") {
		t.Fatalf("job waits for %+v", w)
	}
	c.observe("b-disk", 100*gib, 50*gib)
	c.expectReserved("exec-b", job)
}

func TestPlannerRecordsThatNoExecutorMatches(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	spec := planSpec("orphan", "p1", 0)
	spec.ExecutorSelector = json.RawMessage(`{"labels":{"site":"nowhere"}}`)
	orphan := c.submit(spec)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("unexpected %+v", r)
	}
	if w := c.wait(orphan.ID); w.Reason != "no_executor" {
		t.Fatalf("orphan waits for %+v", w)
	}
}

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
	job := c.submit(planSpec("job", "p1", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on a node whose store is being moved", r.Execution.ClientRequestID)
	}
	if w := c.wait(job.ID); w.Reason != "store_moving" || !strings.Contains(w.Message, "a-vol from /srv/kairo-store to /big/kairo/store") {
		t.Fatalf("job waits for %+v", w)
	}
	if err := c.store.RecordStoreObservation(c.ctx, data.StoreObservation{StoreID: "a-vol", ExecutorID: "exec-a", Root: "/big/kairo/store", Usable: true, MovedFrom: "/srv/kairo-store"}); err != nil {
		t.Fatal(err)
	}
	if r := c.reserve("exec-a"); r == nil {
		t.Fatalf("nothing reserved once the move is done: %+v", c.wait(job.ID))
	}
}

func TestAPublishedHostPortIsTheNodes(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 100)
	c.node("b", 0, 16000, 64, 100)
	for _, id := range []string{"a", "b"} {
		if err := c.store.UpsertExecutor(c.ctx, Executor{ID: "exec-" + id, NodeID: id, Kind: "linux", Attributes: json.RawMessage(`{"site":"` + id + `","pool":"all","runtime":"incus"}`), Enabled: true}); err != nil {
			t.Fatal(err)
		}
		usableScratch(t, c.store, id, "exec-"+id)
	}
	service := func(name, node string) ExecutionSpec {
		spec := planSpec(name, "p1", 0)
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
	bare := planSpec("bare", "p1", 0)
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

func TestPlannerBackfillsAroundAHeldBlockedExecution(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	c.ranHolding(planSpec("running", "p1", 1), 4*gib)
	c.ranHolding(planSpec("big", "p2", 2), 40*gib)
	c.ranHolding(planSpec("greedy", "p3", 0), 12*gib)
	c.submit(planSpec("running", "p1", 1))
	c.start("exec-a")
	big := c.submit(planSpec("big", "p2", 2))
	small := c.submit(planSpec("small", "p3", 1))
	cpu := c.submit(planSpec("cpu", "p3", 0))
	c.expectReserved("exec-a", cpu)
	if w := c.wait(big.ID); w.Reason != "gpu_leased" || !strings.Contains(w.Message, "p1/running") {
		t.Fatalf("big waits for %+v", w)
	}
	if w := c.wait(small.ID); w.Reason != "held_for_earlier" {
		t.Fatalf("small took or waits for %+v", w)
	}
	greedy := c.submit(planSpec("greedy", "p3", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into big's hold", r.Execution.ClientRequestID)
	}
	if w := c.wait(greedy.ID); w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "held for p2/big") {
		t.Fatalf("greedy waits for %+v", w)
	}
}

func TestPlannerStartsPersistentWorkOnWhatIsHeldForLater(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.ranHolding(planSpec("running", "p1", 0), 30*gib)
	c.ranHolding(planSpec("big", "p2", 0), 30*gib)
	c.ranHolding(persistent(planSpec("serve", "p3", 0)), 8*gib)
	c.ranHolding(planSpec("greedy", "p4", 0), 16*gib)
	c.submit(planSpec("running", "p1", 0))
	running := c.start("exec-a")
	big := c.submit(planSpec("big", "p2", 0))
	serve := c.submit(persistent(planSpec("serve", "p3", 0)))
	c.expectReserved("exec-a", serve)
	if w := c.wait(big.ID); w.Reason != "insufficient_ram" {
		t.Fatalf("big waits for %+v", w)
	}
	greedy := c.submit(planSpec("greedy", "p4", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s into big's hold", r.Execution.ClientRequestID)
	}
	if w := c.wait(greedy.ID); w.Reason != "insufficient_ram" {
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

func TestPlannerCountsUsedRAMOnce(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.ranHolding(planSpec("resident", "p1", 0), 20*gib)
	c.ranHolding(planSpec("next", "p2", 0), 24*gib)
	c.submit(planSpec("resident", "p1", 0))
	running := c.start("exec-a")
	c.observe("a-ram", 64*gib, 40*gib)
	next := c.submit(planSpec("next", "p2", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s without knowing what resident uses", r.Execution.ClientRequestID)
	}
	if w := c.wait(next.ID); w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "30.5 GiB ram needed (the most runs like it used, and a margin), 20.0 GiB free") {
		t.Fatalf("next waits for %+v", w)
	}
	used := 20 * gib
	if err := c.store.RecordAttemptUsage(c.ctx, running.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", next)
}

func TestPlannerCountsTheRAMAContainerHoldsNotItsFileCache(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.ranHolding(planSpec("resident", "p1", 0), 20*gib)
	c.ranHolding(planSpec("next", "p2", 0), 24*gib)
	c.submit(planSpec("resident", "p1", 0))
	running := c.start("exec-a")
	c.observe("a-ram", 64*gib, 40*gib)
	next := c.submit(planSpec("next", "p2", 0))
	sampled, held := 20*gib, 5*gib
	if err := c.store.RecordAttemptUsage(c.ctx, running.Attempt.ID, AttemptUsage{RAMBytes: &sampled, RAMHeldBytes: &held}); err != nil {
		t.Fatal(err)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on resident's file cache, which it may grow past", r.Execution.ClientRequestID)
	}
	if w := c.wait(next.ID); w.Reason != "insufficient_ram" {
		t.Fatalf("next waits for %+v", w)
	}
	if err := c.store.RecordAttemptUsage(c.ctx, running.Attempt.ID, AttemptUsage{}); err != nil {
		t.Fatal(err)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s after a sample that failed", r.Execution.ClientRequestID)
	}
	held = 20 * gib
	if err := c.store.RecordAttemptUsage(c.ctx, running.Attempt.ID, AttemptUsage{RAMBytes: &sampled, RAMHeldBytes: &held}); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", next)
}

func TestPlannerLeavesTheOwnersRAMFloorFree(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.ranHolding(planSpec("big", "p1", 0), 2*gib)
	c.ranHolding(planSpec("small", "p2", 0), 512<<20)
	time.Sleep(2 * time.Millisecond)
	stamp := time.Now().UTC()
	total, free := 64*gib, 5*gib
	if err := c.store.RecordObservation(c.ctx, Observation{ResourceID: "a-ram", ObservedAt: stamp.Format(time.RFC3339Nano), ValidUntil: stamp.Add(time.Minute).Format(time.RFC3339Nano),
		TotalBytes: &total, FreeBytes: &free, Evidence: json.RawMessage(`{"floor_bytes":3221225472}`)}); err != nil {
		t.Fatal(err)
	}
	big := c.submit(planSpec("big", "p1", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s under its owner's floor", r.Execution.ClientRequestID)
	}
	if w := c.wait(big.ID); w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "3.0 GiB ram needed (the most runs like it used, and a margin), 2.0 GiB free (3.0 GiB kept free on the node)") {
		t.Fatalf("big waits for %+v", w)
	}
	small := c.submit(planSpec("small", "p2", 0))
	c.expectReserved("exec-a", small)
}

func TestPlannerKillsPersistentWorkForRAM(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.ranHolding(persistent(planSpec("victim", "p1", 0)), 50*gib)
	c.ranHolding(planSpec("waiter", "p2", 0), 24*gib)
	c.submit(persistent(planSpec("victim", "p1", 0)))
	victim := c.start("exec-a")
	waiter := c.submit(planSpec("waiter", "p2", 0))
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

func TestPlannerSaysWhatStoppingWouldLeaveShort(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	serve := persistent(planSpec("serve", "p1", 1))
	collect := planSpec("collect", "p3", 0)
	collect.Preemptible = false
	bench := planSpec("bench", "p2", 1)
	bench.Checkpointable, bench.Preemptible = false, false
	c.ranHolding(serve, 4*gib)
	c.ranHolding(collect, 40*gib)
	c.ranHolding(bench, 22*gib)
	c.submit(serve)
	c.start("exec-a")
	c.submit(collect)
	c.start("exec-a")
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
		!strings.HasPrefix(w.Message, "a: 28.0 GiB ram needed (the most runs like it used, and a margin), 24.0 GiB free even without p1/serve (persistent), so none is stopped for it; and a: 1 GPU(s) needed, 0 usable; leased by p1/serve (persistent)") {
		t.Fatalf("waits for %+v", w)
	}
}

func TestATaskThatNeverRanIsTriedWhereTheMostRAMIsFree(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.node("b", 0, 16000, 64, 500)
	c.observe("a-ram", 64*gib, 20*gib)
	c.observe("b-ram", 64*gib, 40*gib)
	fresh := c.submit(planSpec("fresh", "p", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("a reserved %s", r.Execution.ClientRequestID)
	}
	if w := c.wait(fresh.ID); w.Reason != "awaiting_executor" || !strings.Contains(w.Message, "exec-b") {
		t.Fatalf("fresh waits for %+v", w)
	}
	c.expectReserved("exec-b", fresh)
}

func TestAWorkWhoseRAMIsNotKnownYetHasItsNodeToItselfUntilItSettles(t *testing.T) {
	c := newPlanCluster(t)
	c.store.SetSchedulingPolicy(SchedulingPolicy{RAMSettle: 10 * time.Minute})
	c.node("a", 0, 16000, 64, 500)
	c.ranHolding(planSpec("known", "p", 0), gib)
	c.submit(planSpec("fresh", "p", 0))
	r := c.reserve("exec-a")
	if r == nil {
		t.Fatal("fresh not reserved")
	}
	var unknown bool
	if err := c.store.db.QueryRow(`SELECT ram_unknown FROM leases WHERE id=$1`, r.Lease.ID).Scan(&unknown); err != nil || !unknown {
		t.Fatalf("lease of fresh: ram_unknown %v %v", unknown, err)
	}
	if err := c.store.MarkLeasePrepared(c.ctx, r.Lease.ID, r.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := c.store.AuthorizeLaunch(c.ctx, r)
	if err != nil || !launch.RAMUnknown {
		t.Fatalf("launch: %+v %v", launch, err)
	}
	if err = c.store.ActivateLaunch(c.ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 4000, "proc:4000:starttime:"+launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	known := c.submit(planSpec("known", "p", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside work whose RAM is not known", r.Execution.ClientRequestID)
	}
	if w := c.wait(known.ID); w.Reason != "ram_unknown" || !strings.Contains(w.Message, "p/fresh") {
		t.Fatalf("known waits for %+v", w)
	}
	used := 2 * gib
	if err := c.store.RecordAttemptUsage(c.ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s before fresh ran its settling time", r.Execution.ClientRequestID)
	}
	c.started(launch, 11*time.Minute)
	if err := c.store.RecordAttemptUsage(c.ctx, launch.Attempt.ID, AttemptUsage{RAMBytes: &used}); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", known)
}
