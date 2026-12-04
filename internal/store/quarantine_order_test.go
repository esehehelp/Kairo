package store

import (
	"context"
	"testing"
)

func TestQuarantineRestartDoesNotDependOnWhenTheTerminationIsRecorded(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	quarantineProject(t, store, false)
	ctx := context.Background()
	launch := launchNext(t, store)
	if _, err := store.QuarantineNode(ctx, "node", "tester", "maintenance"); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileNodeQuarantines(ctx); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, launch, 1)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	project, err := store.GetProjectStatus(ctx, "orchestrated")
	if err != nil {
		t.Fatal(err)
	}
	task := project.Tasks[0]
	if task.State == "failed" || len(task.Executions) != 2 || task.Executions[1].Reason != "quarantine_restart" {
		t.Fatalf("terminated task was not restarted: %+v", task)
	}
	if err = store.MarkQuarantineTerminated(ctx, launch.Attempt.ID); err != nil {
		t.Fatal(err)
	}
}
