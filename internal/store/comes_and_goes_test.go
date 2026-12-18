package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
)

func comesAndGoesProject(t *testing.T, store *Store, execution string) string {
	t.Helper()
	parsed := projectSpec(t, `schema_version = 1
[project]
name = "laptop-work"
[[tasks]]
name = "job"
queue = "work"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "job.py"]
cwd = "/work"
`+execution+`
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
`)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, parsed); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var id string
	if err := store.db.QueryRow(`SELECT id FROM execution_requests WHERE task_scope_id IS NOT NULL`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func declareComesAndGoes(t *testing.T, store *Store) {
	t.Helper()
	spec := machine.Spec{Nodes: []machine.Node{{ID: "node", GPUs: []string{"GPU-0"}}}, Hosts: []machine.Host{{ID: "laptop", Nodes: []string{"node"}, ComesAndGoes: true}}}
	if _, err := store.ApplyMachines(context.Background(), spec, false); err != nil {
		t.Fatal(err)
	}
}

func TestANodeThatComesAndGoesTakesNoWorkThatWouldNotOutliveItsGoing(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	declareComesAndGoes(t, store)
	id := comesAndGoesProject(t, store, "checkpointable = false")
	ctx := context.Background()
	if r, err := store.ReserveNext(ctx, "executor"); err != nil || r != nil {
		t.Fatalf("a task that would not outlive the node's going was placed on it: %+v %v", r, err)
	}
	if reason, detail := waitOf(t, store, id); reason != "no_executor" || !strings.Contains(detail, "node comes and goes (comes_and_goes in its host.toml)") || !strings.Contains(detail, "nodes_that_come_and_go = true") {
		t.Fatalf("wait %s %s", reason, detail)
	}
}

func TestANodeThatComesAndGoesTakesPreemptibleWorkAndWorkThatSaysItTakesSuchANode(t *testing.T) {
	for name, execution := range map[string]string{
		"preemptible":            "checkpointable = true\npreemptible = true",
		"continue_after_loss":    "checkpointable = true\ncontinue_after_loss = true",
		"nodes_that_come_and_go": "checkpointable = false\nnodes_that_come_and_go = true",
	} {
		t.Run(name, func(t *testing.T) {
			store := openCoordinationStore(t)
			setupSchedulerInventory(t, store)
			declareComesAndGoes(t, store)
			comesAndGoesProject(t, store, execution)
			if r, err := store.ReserveNext(context.Background(), "executor"); err != nil || r == nil {
				t.Fatalf("a %s task was not placed on a node that comes and goes: %+v %v", name, r, err)
			}
		})
	}
}

func TestANodeNotDeclaredTakesEveryTaskAsBefore(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	comesAndGoesProject(t, store, "checkpointable = false")
	if r, err := store.ReserveNext(context.Background(), "executor"); err != nil || r == nil {
		t.Fatalf("a node not declared to come and go refused a task: %+v %v", r, err)
	}
}

func TestAPreemptibleTaskLostOnANodeThatComesAndGoesGoesOnFromItsLatestCheckpoint(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, orchestrationManifest())); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, launchNext(t, store), 0)
	projectTasks(t, store, "orchestrated")
	train := launchNext(t, store)
	asked, err := store.CheckpointTask(ctx, "orchestrated", "train", "tester")
	if err != nil || len(asked.Commands) != 1 {
		t.Fatalf("checkpoint: %+v %v", asked, err)
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, train.Attempt.ID, train.Lease.ID, train.Lease.CoordinationEpoch, asked.Commands[0], phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, train.Attempt.ID, train.Lease.ID, train.Lease.CoordinationEpoch, asked.Commands[0], "checkpointed", json.RawMessage(`{"continuation_ref":"/srv/ckpt/step-300"}`)); err != nil {
		t.Fatal(err)
	}
	declareComesAndGoes(t, store)
	if n, err := store.MarkExecutorUnknown(ctx, "executor"); err != nil || n != 1 {
		t.Fatalf("mark unknown: %d %v", n, err)
	}
	if task := projectTasks(t, store, "orchestrated")["train"]; task.State != "running" {
		t.Fatalf("a preemptible task lost on a node that comes and goes is %s, not waiting to go on", task.State)
	}
	refreshSchedulerGPU(t, store)
	if err := store.ReconcileResource(ctx, "gpu-0", true); err != nil {
		t.Fatal(err)
	}
	projectTasks(t, store, "orchestrated")
	if got := trainExecutions(t, store); len(got) != 2 || got[0].reason != "loss_continuation" || got[0].continuation != "/srv/ckpt/step-300" {
		t.Fatalf("executions %+v", got)
	}
}

func TestANodeThatComesAndGoesIsAwayAfterThreeMinutesUnheard(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if got, err := store.NodesThatComeAndGo(ctx); err != nil || len(got) != 0 {
		t.Fatalf("no host declared: %+v %v", got, err)
	}
	declareComesAndGoes(t, store)
	heard := func(ago string) {
		t.Helper()
		if _, err := store.exec(ctx, `UPDATE executors SET last_seen_at=$1 WHERE node_id='node'`, ago); err != nil {
			t.Fatal(err)
		}
	}
	heard(time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano))
	if got, err := store.NodesThatComeAndGo(ctx); err != nil || len(got) != 1 || got[0].NodeID != "node" || got[0].Away || got[0].LastHeard == "" {
		t.Fatalf("heard a minute ago: %+v %v", got, err)
	}
	heard(time.Now().UTC().Add(-4 * time.Minute).Format(time.RFC3339Nano))
	if got, err := store.NodesThatComeAndGo(ctx); err != nil || len(got) != 1 || !got[0].Away {
		t.Fatalf("not heard for four minutes: %+v %v", got, err)
	}
}
