package store

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"kairo/internal/store/data"
)

func TestAReservationAbortedBeforeItsLaunchIsPlannedAgainNotFailed(t *testing.T) {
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
	reservation, err := store.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err = store.ReleaseReservation(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch, "a container needs a scratch and an output directory (no usable volatile store)"); err != nil {
		t.Fatal(err)
	}
	var signal string
	if err = store.db.QueryRow(`SELECT COALESCE(exit_signal,'') FROM attempts WHERE id=$1`, launch.Attempt.ID).Scan(&signal); err != nil || signal != NotStartedSignal {
		t.Fatalf("aborted attempt's signal %q %v", signal, err)
	}
	if state := projectTasks(t, store, "orchestrated")["train"].State; state == "failed" {
		t.Fatal("a task failed for a launch aborted on its node before it started")
	}
	if got := trainExecutions(t, store); got[0].reason != "launch_restart" {
		t.Fatalf("executions %+v", got)
	}
}

func TestASuspendThatPublishedNoContinuationGoesOnFromTheLastCheckpoint(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	train := failureProject(t, store, "1")
	publishCheckpoint(t, store, train, "/srv/ckpt/step-100")
	if _, err := store.testExec(`INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at)
		VALUES('cmd_owner',$1,$2,$3,$4,'suspend','owner_use','owner came back','pending',$5,$5)`,
		train.Execution.ID, train.Attempt.ID, train.Lease.ID, train.Lease.CoordinationEpoch, now()); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, train, 1)
	if state := projectTasks(t, store, "orchestrated")["train"].State; state == "failed" {
		t.Fatal("failed although continue_after_failure allows going on from its checkpoint")
	}
	if got := trainExecutions(t, store); got[0].reason != "failure_continuation" || got[0].continuation != "/srv/ckpt/step-100" {
		t.Fatalf("executions %+v", got)
	}
}

func TestAPersistentTaskKilledByKairoIsStartedAgainEvenIfItsAttemptSaysRAMExceeded(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, persistentManifest)); err != nil {
		t.Fatal(err)
	}
	persistentExecutions(t, store)
	launch := startNextPersistent(t, store)
	if err := store.killPersistent(ctx, launch.Attempt.ID, launch.Execution.ID, "", "test", ""); err != nil {
		t.Fatal(err)
	}
	epoch := launch.Lease.CoordinationEpoch
	if err := store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 137, RAMExceededSignal); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err := store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	reasons, _, _ := persistentExecutions(t, store)
	if strings.Join(reasons, " ") != "initial persistent_restart" {
		t.Fatalf("after a kill whose attempt said ram_exceeded: %v", reasons)
	}
}

func TestAStaleLeaseWhoseProcessItsExecutorFoundGoneReleasesItself(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	launch := startRunningExecution(t, store, "orphaned")
	lostOn := func(node string) []string {
		t.Helper()
		ids, err := store.NodeLostAttemptIDs(ctx, node)
		if err != nil {
			t.Fatal(err)
		}
		return ids
	}
	if ids := lostOn("node"); len(ids) != 0 {
		t.Fatalf("lost attempts of a running execution's node %v", ids)
	}
	if stale, _, err := store.ReregisterExecutor(ctx, "executor", nil); err != nil || stale != 1 {
		t.Fatalf("stale %d %v", stale, err)
	}
	if ids := lostOn("node"); len(ids) != 1 || ids[0] != launch.Attempt.ID {
		t.Fatalf("lost attempts of node %v, want %s", ids, launch.Attempt.ID)
	}
	if ids := lostOn("elsewhere"); len(ids) != 0 {
		t.Fatalf("lost attempts of another node %v", ids)
	}
	refreshSchedulerGPU(t, store)
	if n, err := store.ReconcileSafeStaleLeases(ctx); err != nil || n != 0 {
		t.Fatalf("released with its process not known gone: %d %v", n, err)
	}
	if n, err := store.ConfirmAttemptsAbsent(ctx, "other-executor", []AbsentAttempt{{AttemptID: launch.Attempt.ID, ExecutorID: "other-executor"}}); err != nil || n != 0 {
		t.Fatalf("confirmed by another executor: %d %v", n, err)
	}
	if n, err := store.ConfirmAttemptsAbsent(ctx, "executor", []AbsentAttempt{{AttemptID: launch.Attempt.ID, ExecutorID: "executor"}}); err != nil || n != 1 {
		t.Fatalf("confirmed %d %v", n, err)
	}
	if ids := lostOn("node"); len(ids) != 0 {
		t.Fatalf("lost attempts once told absent %v", ids)
	}
	refreshSchedulerGPU(t, store)
	if n, err := store.ReconcileSafeStaleLeases(ctx); err != nil || n != 1 {
		t.Fatalf("released %d %v", n, err)
	}
	var state string
	if err := store.db.QueryRow(`SELECT state FROM leases WHERE id=$1`, launch.Lease.ID).Scan(&state); err != nil || state != "released" {
		t.Fatalf("lease %s %v", state, err)
	}
}

func TestTaskDetailGivesEachCheckpointItsRunSnapshot(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	train := failureProject(t, store, "")
	publishCheckpoint(t, store, train, "/kairo/output/checkpoints/step-100.pt")
	var commandID string
	if err := store.db.QueryRow(`SELECT id FROM commands WHERE attempt_id=$1 AND state='checkpointed'`, train.Attempt.ID).Scan(&commandID); err != nil {
		t.Fatal(err)
	}
	snapshot := func() *CheckpointView {
		t.Helper()
		detail, err := store.GetTaskDetail(ctx, "orchestrated", "train")
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range detail.Executions {
			for _, a := range e.Attempts {
				for i := range a.Checkpoints {
					if a.Checkpoints[i].CommandID == commandID {
						return &a.Checkpoints[i]
					}
				}
			}
		}
		t.Fatalf("checkpoint %s not shown", commandID)
		return nil
	}
	if cp := snapshot(); cp.Snapshot != nil || !strings.Contains(cp.SnapshotNote, "no run snapshot is known") {
		t.Fatalf("before any snapshot: %+v", cp)
	}
	stamp := now()
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,name,created_at,updated_at,checkpoint_command_id)
		VALUES('obj_snap','run-snapshot',$1,'d-scratch','executor','D:/kairo','D:/kairo/outputs/x',$2,'packed','durable',$3,$4,$4,$5)`,
		train.RunID+"~3", train.Execution.ProjectScopeID, "run-snapshots/"+train.RunID+"~3", stamp, commandID); err != nil {
		t.Fatal(err)
	}
	if cp := snapshot(); cp.Snapshot == nil || cp.Snapshot.ObjectID != "obj_snap" || cp.Snapshot.Name != "run-snapshots/"+train.RunID+"~3" || cp.Snapshot.State != "packed" || cp.SnapshotNote != "" {
		t.Fatalf("with its snapshot: %+v", cp)
	}
	if c, err := store.GetCommand(ctx, commandID); err != nil || c.Snapshot == nil || c.Snapshot.ObjectID != "obj_snap" || c.Snapshot.CommandID != commandID || c.InSnapshotOf != nil {
		t.Fatalf("the command: %+v %v", c, err)
	}
}

func TestACheckpointOvertakenBeforeTheNextSnapshotSaysWhoseSnapshotHoldsIt(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	train := failureProject(t, store, "")
	publishCheckpoint(t, store, train, "/kairo/output/checkpoints/step-100.pt")
	publishCheckpoint(t, store, train, "/kairo/output/checkpoints/step-200.pt")
	var older, newer, olderAt string
	if err := store.db.QueryRow(`SELECT (array_agg(id ORDER BY updated_at,id))[1],(array_agg(id ORDER BY updated_at,id))[2],(array_agg(updated_at ORDER BY updated_at,id))[1]
		FROM commands WHERE attempt_id=$1 AND state='checkpointed'`, train.Attempt.ID).Scan(&older, &newer, &olderAt); err != nil {
		t.Fatal(err)
	}
	at, err := time.Parse(time.RFC3339Nano, olderAt)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,name,snapshot_since,created_at,updated_at,checkpoint_command_id)
		VALUES('obj_snap','run-snapshot',$1,'d-scratch','executor','D:/kairo','D:/kairo/outputs/x',$2,'packed','durable',$3,$4,$5,$5,$6)`,
		train.RunID+"~2", train.Execution.ProjectScopeID, "run-snapshots/"+train.RunID+"~2", at.Add(-time.Minute).Format(time.RFC3339Nano), now(), newer); err != nil {
		t.Fatal(err)
	}
	detail, err := store.GetTaskDetail(ctx, "orchestrated", "train")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]CheckpointView{}
	for _, e := range detail.Executions {
		for _, a := range e.Attempts {
			for _, cp := range a.Checkpoints {
				seen[cp.CommandID] = cp
			}
		}
	}
	if cp := seen[newer]; cp.Snapshot == nil || cp.Snapshot.ObjectID != "obj_snap" {
		t.Fatalf("the later checkpoint: %+v", cp)
	}
	cp := seen[older]
	if cp.Snapshot != nil || cp.InSnapshotOf == nil || cp.InSnapshotOf.CommandID != newer || cp.InSnapshotOf.ObjectID != "obj_snap" || !strings.Contains(cp.SnapshotNote, "is not kept") {
		t.Fatalf("the overtaken checkpoint: %+v", cp)
	}
	if c, err := store.GetCommand(ctx, older); err != nil || c.Snapshot != nil || c.InSnapshotOf == nil || c.InSnapshotOf.CommandID != newer {
		t.Fatalf("the overtaken command: %+v %v", c, err)
	}
}

func TestTheRunSnapshotsOfATaskAreListedWithItsOutputsUnderItsName(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	train := failureProject(t, store, "")
	stamp := now()
	for _, o := range []struct{ id, source string }{{"obj_snap_train", train.RunID + "~1"}, {"obj_snap_other", "exe_other~1"}} {
		if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,name,created_at,updated_at)
			VALUES($1,'run-snapshot',$2,'d-scratch','executor','D:/kairo','D:/kairo/outputs/x',$3,'packed','durable',$4,$5,$5)`,
			o.id, o.source, train.Execution.ProjectScopeID, "run-snapshots/"+o.source, stamp); err != nil {
			t.Fatal(err)
		}
	}
	for _, filter := range []data.DataObjectFilter{{Project: "orchestrated", Task: "train"}, {Project: "orchestrated", Execution: train.Execution.ID}} {
		objects, err := store.DataObjects(ctx, filter)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, o := range objects {
			ids = append(ids, o.ID)
			if o.ID == "obj_snap_train" && (o.Task == nil || *o.Task != "train") {
				t.Fatalf("%+v: the snapshot's task %v", filter, o.Task)
			}
		}
		if !slices.Contains(ids, "obj_snap_train") || slices.Contains(ids, "obj_snap_other") {
			t.Fatalf("%+v listed %v", filter, ids)
		}
	}
}

func TestACheckpointCommandSaysWhenItsSnapshotWasEmptiedOrItsAttemptEnded(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	train := failureProject(t, store, "")
	publishCheckpoint(t, store, train, "/kairo/output/checkpoints/step-100.pt")
	var commandID string
	if err := store.db.QueryRow(`SELECT id FROM commands WHERE attempt_id=$1 AND state='checkpointed'`, train.Attempt.ID).Scan(&commandID); err != nil {
		t.Fatal(err)
	}
	if c, err := store.GetCommand(ctx, commandID); err != nil || c.Snapshot != nil || c.AttemptEnded {
		t.Fatalf("running, no snapshot yet: %+v %v", c, err)
	}
	stamp := now()
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,name,files,dropped_at,created_at,updated_at,checkpoint_command_id)
		VALUES('obj_empty','run-snapshot',$1,'d-scratch','executor','D:/kairo','D:/kairo/outputs/x',$2,'packed','temporal',$3,0,$4,$4,$4,$5)`,
		train.RunID+"~4", train.Execution.ProjectScopeID, "run-snapshots/"+train.RunID+"~4", stamp, commandID); err != nil {
		t.Fatal(err)
	}
	if c, err := store.GetCommand(ctx, commandID); err != nil || c.Snapshot == nil || !c.Snapshot.Dropped || c.Snapshot.Files == nil || *c.Snapshot.Files != 0 {
		t.Fatalf("an emptied snapshot: %+v %v", c.Snapshot, err)
	}
	if _, err := store.testExec(`DELETE FROM data_objects WHERE id='obj_empty'`); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, train, 0)
	if c, err := store.GetCommand(ctx, commandID); err != nil || c.Snapshot != nil || !c.AttemptEnded {
		t.Fatalf("ended with no snapshot: %+v %v", c, err)
	}
}

func TestDataListGivesTheRemakeChainBothWays(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	train := failureProject(t, store, "")
	stamp := now()
	for _, o := range []struct{ id, source string }{{"obj_new", train.RunID}, {"obj_old", "exe_older"}} {
		if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,created_at,updated_at)
			VALUES($1,'output',$2,'d-scratch','executor','D:/kairo','D:/kairo/outputs/x',$3,'packed','temporal',$4,$4)`, o.id, o.source, train.Execution.ProjectScopeID, stamp); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`UPDATE data_objects SET regenerated_as='obj_new' WHERE id='obj_old'`); err != nil {
		t.Fatal(err)
	}
	objects, err := store.DataObjects(ctx, data.DataObjectFilter{Project: "orchestrated"})
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range objects {
		switch o.ID {
		case "obj_new":
			if o.RegeneratedFrom == nil || *o.RegeneratedFrom != "obj_old" || o.RegeneratedAs != nil {
				t.Fatalf("the remade object: %+v", o)
			}
		case "obj_old":
			if o.RegeneratedAs == nil || *o.RegeneratedAs != "obj_new" || o.RegeneratedFrom != nil {
				t.Fatalf("the object it was remade from: %+v", o)
			}
		}
	}
}
