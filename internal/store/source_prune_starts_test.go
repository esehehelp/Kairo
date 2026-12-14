package store

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"kairo/internal/id"
	"kairo/internal/machine"
)

func TestACodeSnapshotAStreamStartsFromIsKeptWhileTheReadingTaskLives(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	declareTestStore(t, store, machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "D:/kairo", Filesystem: "D:"})
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointTrainSpec)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	train := authorizeNext(t, store)
	staged, other := testSnapshot(t, store, "staged"), testSnapshot(t, store, "other")
	checkpoint := id.New("cmd")
	if _, err := store.testExec(`INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at)
		VALUES($1,$2,$3,$4,$5,'checkpoint','operator_checkpoint','test','checkpointed',$6,$6)`,
		checkpoint, train.Execution.ID, train.Attempt.ID, train.Lease.ID, train.Lease.CoordinationEpoch, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointEvalSpec(checkpoint))); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-SourceRetention - 24*time.Hour).UTC().Format(time.RFC3339Nano)
	for _, statement := range []string{
		`UPDATE execution_requests SET state='terminal',stream_snapshot_id='` + staged + `' WHERE id='` + train.Execution.ID + `'`,
		`UPDATE orchestration_tasks SET state='succeeded' WHERE name='train'`,
		`UPDATE orchestration_tasks SET execution_template_json=(execution_template_json::jsonb||'{"stream_starts":{"text":"model"}}'::jsonb)::text WHERE name='eval'`,
		`UPDATE source_snapshots SET created_at='` + old + `'`,
	} {
		if _, err := store.testExec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	pruned, _, err := store.PruneSourceSnapshots(ctx, time.Now().Add(-SourceRetention))
	if err != nil || slices.Contains(pruned, staged) || !slices.Contains(pruned, other) {
		t.Fatalf("removed %v %v: the stages snapshot %s of the checkpoint a pending task's stream starts from is to be kept, the unused %s removed", pruned, err, staged, other)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET execution_template_json=jsonb_set(execution_template_json::jsonb,'{inputs,0,checkpoint}','"latest"')::text WHERE name='eval'`); err != nil {
		t.Fatal(err)
	}
	if pruned, _, err = store.PruneSourceSnapshots(ctx, time.Now().Add(-SourceRetention)); err != nil || len(pruned) != 0 {
		t.Fatalf("removed %v %v while the pending task starts from the latest checkpoint", pruned, err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET state='succeeded' WHERE name='eval'`); err != nil {
		t.Fatal(err)
	}
	if pruned, _, err = store.PruneSourceSnapshots(ctx, time.Now().Add(-SourceRetention)); err != nil || !slices.Equal(pruned, []string{staged}) {
		t.Fatalf("removed %v %v once the reading task ended", pruned, err)
	}
}

func TestAPlannedExecutionOfARemovedSnapshotBlocksItsTask(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointTrainSpec)); err != nil {
		t.Fatal(err)
	}
	gone := testSnapshot(t, store, "gone")
	if _, err := store.testExec(`UPDATE source_snapshots SET pruned_at=$1,list='' WHERE id=$2`, now(), gone); err != nil {
		t.Fatal(err)
	}
	if err := store.planProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	decisions, err := store.pendingOrchestrationDecisions(ctx)
	if err != nil || len(decisions) != 1 {
		t.Fatalf("planned: %d %v", len(decisions), err)
	}
	decision := decisions[0]
	decision.Spec.SourceSnapshot = gone
	if err := store.submitOrchestrationDecision(ctx, decision); err != nil {
		t.Fatalf("a planned execution of a removed snapshot failed its submit: %v", err)
	}
	var state, result string
	if err := store.db.QueryRowContext(ctx, `SELECT state,COALESCE(result_json,'') FROM orchestration_tasks WHERE name='train'`).Scan(&state, &result); err != nil {
		t.Fatal(err)
	}
	if state != "blocked" || !strings.Contains(result, "was removed at") {
		t.Fatalf("the task: %s %s", state, result)
	}
}

func TestARemovedSnapshotIsKeptFromAReuploadAndARerun(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	kept := testSnapshot(t, store, "kept")
	old := time.Now().Add(-SourceRetention - 24*time.Hour).UTC().Format(time.RFC3339Nano)
	if _, err := store.testExec(`UPDATE source_snapshots SET created_at=$1`, old); err != nil {
		t.Fatal(err)
	}
	before, err := store.SourceSnapshotByID(ctx, kept)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.TouchSourceSnapshot(ctx, kept); err != nil {
		t.Fatal(err)
	}
	if after, err := store.SourceSnapshotByID(ctx, kept); err != nil || after.CreatedAt != before.CreatedAt {
		t.Fatalf("sending a kept snapshot again changed when it was made: %s, was %s %v", after.CreatedAt, before.CreatedAt, err)
	}
	if pruned, _, err := store.PruneSourceSnapshots(ctx, time.Now().Add(-SourceRetention)); err != nil || len(pruned) != 0 {
		t.Fatalf("removed %v %v right after it was sent again", pruned, err)
	}
	if _, err := store.testExec(`UPDATE source_snapshots SET pruned_at=$1,list='' WHERE id=$2`, now(), kept); err != nil {
		t.Fatal(err)
	}
	gone, err := snapshotGoneTx(ctx, store.db, kept)
	if err != nil || !strings.Contains(gone, "was removed at") {
		t.Fatalf("a removed snapshot at submit: %q %v", gone, err)
	}
	if gone, err = snapshotGoneTx(ctx, store.db, "src_unknown"); err != nil || !strings.Contains(gone, "is not recorded") {
		t.Fatalf("an unknown snapshot at submit: %q %v", gone, err)
	}
}
