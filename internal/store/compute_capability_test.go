package store

import (
	"context"
	"strings"
	"testing"
)

func TestAGPUBelowTheComputeCapabilityAskedIsNotReserved(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.testExec(`UPDATE resource_instances SET attributes_json='{"uuid":"GPU-0","compute_capability":"6.1"}' WHERE id='gpu-0'`); err != nil {
		t.Fatal(err)
	}
	spec := schedulerExecutionSpec("needs-volta")
	spec.Exclusive[0].MinComputeCapability = "7.0"
	execution, _, err := store.SubmitExecution(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	if reservation, err := store.ReserveNext(ctx, "executor"); err != nil || reservation != nil {
		t.Fatalf("reserved on a GPU of compute capability 6.1: %+v %v", reservation, err)
	}
	var reason, detail string
	if err := store.db.QueryRow(`SELECT reason_code,detail_json FROM admission_waits WHERE execution_id=$1`, execution.ID).Scan(&reason, &detail); err != nil || !strings.Contains(detail, "compute capability 7.0") {
		t.Fatalf("wait %s %s %v", reason, detail, err)
	}
	if _, err := store.testExec(`UPDATE resource_instances SET attributes_json='{"uuid":"GPU-0","compute_capability":"8.6"}' WHERE id='gpu-0'`); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if reservation, err := store.ReserveNext(ctx, "executor"); err != nil || reservation == nil || reservation.Execution.ID != execution.ID {
		t.Fatalf("not reserved on a GPU of compute capability 8.6: %+v %v", reservation, err)
	}
	bad := schedulerExecutionSpec("bad-cc")
	bad.Exclusive[0].MinComputeCapability = "volta"
	if _, _, err := store.SubmitExecution(ctx, bad); err == nil {
		t.Fatal("a compute capability that is no major.minor was taken")
	}
}
