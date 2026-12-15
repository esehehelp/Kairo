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

func TestTheDaemonsFloorKeepsTasksThatNameNoneOffOldGPUs(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	store.SetSchedulingPolicy(SchedulingPolicy{GPUMinComputeCapability: "7.5"})
	if _, err := store.testExec(`UPDATE resource_instances SET attributes_json='{"uuid":"GPU-0","compute_capability":"6.1"}' WHERE id='gpu-0'`); err != nil {
		t.Fatal(err)
	}
	plain, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec("names-none"))
	if err != nil {
		t.Fatal(err)
	}
	if reservation, err := store.ReserveNext(ctx, "executor"); err != nil || reservation != nil {
		t.Fatalf("a task naming no compute capability reserved a 6.1 GPU under a 7.5 floor: %+v %v", reservation, err)
	}
	var detail string
	if err := store.db.QueryRow(`SELECT detail_json FROM admission_waits WHERE execution_id=$1`, plain.ID).Scan(&detail); err != nil || !strings.Contains(detail, "gpu_min_compute_capability") {
		t.Fatalf("wait %s %v", detail, err)
	}
	pascal := schedulerExecutionSpec("runs-on-pascal")
	pascal.Exclusive[0].MinComputeCapability = "6.0"
	opted, _, err := store.SubmitExecution(ctx, pascal)
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil || reservation.Execution.ID != opted.ID {
		t.Fatalf("a task that says it runs on 6.0 was not given the 6.1 GPU: %+v %v", reservation, err)
	}
	if err := store.ValidateReservation(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatalf("its reservation does not hold: %v", err)
	}
}
