package store

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

const pendingManifest = `schema_version = 1
[project]
name = "p"
[[tasks]]
name = "train"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["train", "x"]
cwd = "/work"
[tasks.execution.executor]
labels = { pool = "all" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
[[tasks]]
name = "decay"
queue = "q"
depends_on = ["train"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["decay", "x"]
cwd = "/work"
[tasks.execution.executor]
labels = { pool = "all" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
`

func historySpec(name string, argv ...string) ExecutionSpec {
	spec := planSpec(name, "p", 0)
	spec.Argv = argv
	return spec
}

func TestWorkADependencyReleasesGoesBeforeLongerWorkWaitingForItsDevice(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(historySpec("train-0", "train", "x"), time.Hour)
	c.ran(historySpec("decay-0", "decay", "x"), 10*time.Minute)
	c.ran(historySpec("long-0", "long", "x"), 5*time.Hour)
	if _, err := c.store.ApplyProject(c.ctx, projectSpec(t, pendingManifest)); err != nil {
		t.Fatal(err)
	}
	if err := c.store.ReconcileProjectTasks(c.ctx); err != nil {
		t.Fatal(err)
	}
	train := c.start("exec-a")
	c.started(train, 50*time.Minute)
	long := planSpec("long-1", "p", 1)
	long.Argv = []string{"long", "x"}
	waiting := c.submit(long)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s beside train", r.Execution.ClientRequestID)
	}
	epoch := train.Lease.CoordinationEpoch
	if err := c.store.RecordTerminal(c.ctx, train.Attempt.ID, train.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	c.observe("gpu-GPU-a-0", 24*gib, 23*gib)
	if err := c.store.FinalizeQuiescence(c.ctx, train.Attempt.ID, train.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s before decay was submitted", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiting.ID); w.Reason != "held_for_earlier" {
		t.Fatalf("long-1 waits for %+v", w)
	}
	if err := c.store.ReconcileProjectTasks(c.ctx); err != nil {
		t.Fatal(err)
	}
	r := c.reserve("exec-a")
	if r == nil || !strings.Contains(r.Execution.ClientRequestID, "orchestration") || r.Execution.ID == waiting.ID {
		t.Fatalf("reserved %+v, want decay", r)
	}
}

func TestLongerWorkADependencyReleasesWaitsBehindShorterWork(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(historySpec("train-0", "train", "x"), time.Hour)
	c.ran(historySpec("decay-0", "decay", "x"), 5*time.Hour)
	c.ran(historySpec("short-0", "short", "x"), 10*time.Minute)
	if _, err := c.store.ApplyProject(c.ctx, projectSpec(t, pendingManifest)); err != nil {
		t.Fatal(err)
	}
	if err := c.store.ReconcileProjectTasks(c.ctx); err != nil {
		t.Fatal(err)
	}
	train := c.start("exec-a")
	c.started(train, 50*time.Minute)
	short := planSpec("short-1", "p", 1)
	short.Argv = []string{"short", "x"}
	waiting := c.submit(short)
	epoch := train.Lease.CoordinationEpoch
	if err := c.store.RecordTerminal(c.ctx, train.Attempt.ID, train.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	c.observe("gpu-GPU-a-0", 24*gib, 23*gib)
	if err := c.store.FinalizeQuiescence(c.ctx, train.Attempt.ID, train.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", waiting)
}

func TestAServerOnADeviceHeldForWorkADependencyReleasesIsNotKilledForLaterWork(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ran(historySpec("train-0", "train", "x"), time.Hour)
	c.ran(historySpec("decay-0", "decay", "x"), 10*time.Minute)
	c.ran(historySpec("long-0", "long", "x"), 5*time.Hour)
	c.ranHolding(persistent(planSpec("serve", "s", 1)), 4*gib)
	if _, err := c.store.ApplyProject(c.ctx, projectSpec(t, pendingManifest)); err != nil {
		t.Fatal(err)
	}
	if err := c.store.ReconcileProjectTasks(c.ctx); err != nil {
		t.Fatal(err)
	}
	train := c.start("exec-a")
	c.started(train, 50*time.Minute)
	long := planSpec("long-1", "p", 1)
	long.Argv = []string{"long", "x"}
	waiting := c.submit(long)
	epoch := train.Lease.CoordinationEpoch
	if err := c.store.RecordTerminal(c.ctx, train.Attempt.ID, train.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	c.observe("gpu-GPU-a-0", 24*gib, 23*gib)
	if err := c.store.FinalizeQuiescence(c.ctx, train.Attempt.ID, train.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	c.submit(persistent(planSpec("serve", "s", 1)))
	serve := c.start("exec-a")
	if !strings.Contains(serve.Execution.ClientRequestID, "serve") {
		t.Fatalf("started %s, not the server", serve.Execution.ClientRequestID)
	}
	if _, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil {
		t.Fatal(err)
	}
	if _, kills := stopsAsked(t, c.store, serve.Attempt.ID); kills != 0 {
		t.Fatalf("serve killed %d times for long-1, which decay is ahead of", kills)
	}
	if w := c.wait(waiting.ID); w.Reason != "held_for_earlier" {
		t.Fatalf("long-1 waits for %+v", w)
	}
	if err := c.store.ReconcileProjectTasks(c.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil {
		t.Fatal(err)
	}
	if _, kills := stopsAsked(t, c.store, serve.Attempt.ID); kills != 1 {
		t.Fatalf("serve killed %d times once decay was submitted", kills)
	}
}

func TestADeviceADependencyReleasesIsHeldOnAFreeGPUNotOnAServers(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 2, 16000, 64, 500)
	c.ran(historySpec("train-0", "train", "x"), time.Hour)
	c.ran(historySpec("decay-0", "decay", "x"), 10*time.Minute)
	c.ran(historySpec("long-0", "long", "x"), 5*time.Hour)
	c.ranHolding(persistent(planSpec("serve", "s", 1)), 4*gib)
	c.submit(persistent(planSpec("serve", "s", 1)))
	serve := c.start("exec-a")
	if !strings.Contains(serve.Execution.ClientRequestID, "serve") {
		t.Fatalf("started %s, not the server", serve.Execution.ClientRequestID)
	}
	if _, err := c.store.ApplyProject(c.ctx, projectSpec(t, pendingManifest)); err != nil {
		t.Fatal(err)
	}
	if err := c.store.ReconcileProjectTasks(c.ctx); err != nil {
		t.Fatal(err)
	}
	train := c.start("exec-a")
	c.started(train, 50*time.Minute)
	epoch := train.Lease.CoordinationEpoch
	if err := c.store.RecordTerminal(c.ctx, train.Attempt.ID, train.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	c.observe("gpu-GPU-a-0", 24*gib, 23*gib)
	c.observe("gpu-GPU-a-1", 24*gib, 23*gib)
	if err := c.store.FinalizeQuiescence(c.ctx, train.Attempt.ID, train.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	long := planSpec("long-1", "p", 1)
	long.Argv = []string{"long", "x"}
	waiting := c.submit(long)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on the GPU decay is to take", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiting.ID); w.Reason != "held_for_earlier" {
		t.Fatalf("long-1 waits for %+v", w)
	}
	if err := c.store.ReconcileProjectTasks(c.ctx); err != nil {
		t.Fatal(err)
	}
	if r := c.reserve("exec-a"); r == nil || !strings.Contains(r.Execution.ClientRequestID, "orchestration") {
		t.Fatalf("reserved %+v, want decay", r)
	}
	if _, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil {
		t.Fatal(err)
	}
	if _, kills := stopsAsked(t, c.store, serve.Attempt.ID); kills != 0 {
		t.Fatalf("serve killed %d times with a GPU free for decay", kills)
	}
}

func TestWorkADependencyReleasesNeedingTwoGPUsHoldsTheFreeOneBesideAServers(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 3, 16000, 64, 500)
	c.ran(historySpec("train-0", "train", "x"), time.Hour)
	c.ran(historySpec("decay-0", "decay", "x"), 10*time.Minute)
	c.ran(historySpec("long-0", "long", "x"), 5*time.Hour)
	c.ranHolding(persistent(planSpec("serve-1", "s1", 1)), 4*gib)
	c.ranHolding(persistent(planSpec("serve-2", "s2", 1)), 4*gib)
	for _, name := range []string{"serve-1", "serve-2"} {
		c.submit(persistent(planSpec(name, "s"+name[len(name)-1:], 1)))
		c.start("exec-a")
	}
	manifest := strings.Replace(pendingManifest, "argv = [\"decay\", \"x\"]\ncwd = \"/work\"\n[tasks.execution.executor]\nlabels = { pool = \"all\" }\n[[tasks.execution.exclusive]]\nkind = \"gpu\"\ncount = 1", "argv = [\"decay\", \"x\"]\ncwd = \"/work\"\n[tasks.execution.executor]\nlabels = { pool = \"all\" }\n[[tasks.execution.exclusive]]\nkind = \"gpu\"\ncount = 2", 1)
	if manifest == pendingManifest {
		t.Fatal("decay not made to need two GPUs")
	}
	if _, err := c.store.ApplyProject(c.ctx, projectSpec(t, manifest)); err != nil {
		t.Fatal(err)
	}
	if err := c.store.ReconcileProjectTasks(c.ctx); err != nil {
		t.Fatal(err)
	}
	train := c.start("exec-a")
	c.started(train, 50*time.Minute)
	epoch := train.Lease.CoordinationEpoch
	if err := c.store.RecordTerminal(c.ctx, train.Attempt.ID, train.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		c.observe(fmt.Sprintf("gpu-GPU-a-%d", i), 24*gib, 23*gib)
	}
	if err := c.store.FinalizeQuiescence(c.ctx, train.Attempt.ID, train.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	long := planSpec("long-1", "p", 1)
	long.Argv = []string{"long", "x"}
	waiting := c.submit(long)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on the free GPU decay is to take", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiting.ID); w.Reason != "held_for_earlier" {
		t.Fatalf("long-1 waits for %+v", w)
	}
}
