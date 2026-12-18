package store

import (
	"context"
	"strings"
	"testing"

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
	spec := machine.Spec{Nodes: []machine.Node{{ID: "node"}}, Hosts: []machine.Host{{ID: "laptop", Nodes: []string{"node"}, ComesAndGoes: true}}}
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
