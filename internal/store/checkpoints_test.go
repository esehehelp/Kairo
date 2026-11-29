package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

// A running checkpointable attempt that has gone long without a checkpoint is
// asked for one (one in flight at a time); a checkpoint it publishes that is
// a path of its node is imported once, as checkpoints/<task>/<name>; a
// reference that is no path is left alone. An import whose source is gone,
// or that an operator cancels, is abandoned and can be made again.
func TestRunningWorkIsAskedForCheckpointsAndWhatItPublishesIsKept(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "win-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store, machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"})
	if _, err := store.ApplyProject(ctx, projectSpec(t, orchestrationManifest())); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, launchNext(t, store), 0) // prepare: not checkpointable
	projectTasks(t, store, "orchestrated")
	train := launchNext(t, store)
	attempt, lease, epoch := train.Attempt.ID, train.Lease.ID, train.Lease.CoordinationEpoch

	if commands, err := store.RequestDueCheckpoints(ctx, time.Hour); err != nil || len(commands) != 0 {
		t.Fatalf("asked an attempt that just started: %v %v", commands, err)
	}
	if _, err := store.testExec(`UPDATE attempts SET started_at='2026-01-01T00:00:00Z' WHERE id=$1`, attempt); err != nil {
		t.Fatal(err)
	}
	// only a project that has published a path checkpoint is asked
	if commands, err := store.RequestDueCheckpoints(ctx, time.Hour); err != nil || len(commands) != 0 {
		t.Fatalf("asked a project that never published a path: %v %v", commands, err)
	}
	operator, err := store.CheckpointTask(ctx, "orchestrated", "train", "tester")
	if err != nil || len(operator.Commands) != 1 {
		t.Fatalf("operator checkpoint: %+v %v", operator, err)
	}
	if err = store.AckCommand(ctx, attempt, lease, epoch, operator.Commands[0], "checkpointed", json.RawMessage(`{"continuation_ref":"D:\\ckpt\\train\\step_100.pt"}`)); err != nil {
		t.Fatal(err)
	}
	// These offsets reverse the order of the timestamp strings around the cutoff.
	recent := time.Now().In(time.FixedZone("", -12*3600)).Format(time.RFC3339Nano)
	if _, err = store.testExec(`UPDATE commands SET created_at=$1 WHERE id=$2`, recent, operator.Commands[0]); err != nil {
		t.Fatal(err)
	}
	if commands, err := store.RequestDueCheckpoints(ctx, time.Hour); err != nil || len(commands) != 0 {
		t.Fatalf("asked after a recent checkpoint: %v %v", commands, err)
	}
	if _, err = store.testExec(`UPDATE commands SET created_at='2026-01-01T00:00:00Z' WHERE id=$1`, operator.Commands[0]); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour).In(time.FixedZone("", 12*3600)).Format(time.RFC3339Nano)
	if _, err = store.testExec(`UPDATE attempts SET started_at=$1 WHERE id=$2`, old, attempt); err != nil {
		t.Fatal(err)
	}
	commands, err := store.RequestDueCheckpoints(ctx, time.Hour)
	if err != nil || len(commands) != 1 {
		t.Fatalf("an attempt running for hours not asked: %v %v", commands, err)
	}
	if again, err := store.RequestDueCheckpoints(ctx, time.Hour); err != nil || len(again) != 0 {
		t.Fatalf("asked again while one is in flight: %v %v", again, err)
	}
	polled, err := store.PollCommands(ctx, attempt, lease, epoch)
	if err != nil || len(polled) != 1 || polled[0].ID != commands[0] || polled[0].Kind != "checkpoint" || polled[0].Origin != "data_protection" {
		t.Fatalf("poll: %+v %v", polled, err)
	}
	ref := "D:/ckpt/train/step_200.pt"
	if err = store.AckCommand(ctx, attempt, lease, epoch, commands[0], "checkpointed", json.RawMessage(`{"continuation_ref":"`+ref+`"}`)); err != nil {
		t.Fatal(err)
	}
	if again, err := store.RequestDueCheckpoints(ctx, time.Hour); err != nil || len(again) != 0 {
		t.Fatalf("asked again right after a checkpoint: %v %v", again, err)
	}

	objectID, err := store.ProtectCheckpoint(ctx, attempt, ref)
	if err != nil || objectID == "" {
		t.Fatalf("checkpoint not kept: %q %v", objectID, err)
	}
	if again, err := store.ProtectCheckpoint(ctx, attempt, ref); err != nil || again != objectID {
		t.Fatalf("kept twice: %q %v", again, err)
	}
	if none, err := store.ProtectCheckpoint(ctx, attempt, "checkpoint://step-200"); err != nil || none != "" {
		t.Fatalf("a reference that is no path: %q %v", none, err)
	}
	objects, err := store.DataObjects(ctx, data.DataObjectFilter{Project: "orchestrated", Kind: data.ObjectImport})
	if err != nil || len(objects) != 1 {
		t.Fatalf("objects %+v %v", objects, err)
	}
	o := objects[0]
	if o.ID != objectID || o.Name == nil || *o.Name != "checkpoints/train/step_200.pt" || o.SourcePath != ref || o.StoreID != "d-scratch" || o.State != "packing" {
		t.Fatalf("checkpoint object %+v", o)
	}

	if err = store.AbandonPack(ctx, "executor", objectID, "no such file"); !errors.Is(err, data.ErrNotAbandonable) {
		t.Fatalf("abandoned by an executor not packing it: %v", err)
	}
	if err = store.AbandonPack(ctx, "win-exec", objectID, "no such file"); err != nil {
		t.Fatal(err)
	}
	objects, _ = store.DataObjects(ctx, data.DataObjectFilter{Project: "orchestrated", Kind: data.ObjectImport})
	if objects[0].State != "abandoned" || objects[0].SourceState != "kept" {
		t.Fatalf("abandoned object %+v", objects[0])
	}
	orders, err := store.PacksToMake(ctx, "win-exec")
	if err != nil || len(orders) != 0 {
		t.Fatalf("an abandoned import ordered packed: %+v %v", orders, err)
	}
	second, err := store.ProtectCheckpoint(ctx, attempt, ref)
	if err != nil || second == "" || second == objectID {
		t.Fatalf("the path not imported again once abandoned: %q %v", second, err)
	}
	if err = store.CancelImport(ctx, second, "tester"); err != nil {
		t.Fatal(err)
	}
	if err = store.CancelImport(ctx, second, "tester"); err != nil {
		t.Fatalf("cancelled twice: %v", err)
	}
	if err = store.CancelImport(ctx, "obj_none", "tester"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an unknown object cancelled: %v", err)
	}
}

func TestCheckpointNamesAndPaths(t *testing.T) {
	for ref, want := range map[string]bool{`D:\ckpt\a.pt`: true, "d:/ckpt": true, "/srv/ckpt/a.pt": true, "//host/share": false, "checkpoint://x": false, "a.pt": false, "C:": false} {
		if data.NodePath(ref) != want {
			t.Fatalf("nodePath(%q) = %v", ref, !want)
		}
	}
	if got := data.CheckpointName("train", `D:\ckpt\run\step_1.pt`); got != "checkpoints/train/step_1.pt" {
		t.Fatal(got)
	}
	if got := data.CheckpointName("train", "/srv/ckpt/run/"); got != "checkpoints/train/run" {
		t.Fatal(got)
	}
}

// An output's or a scratch's pack its executor finds the directory of gone is
// abandoned (its source settled deleted, event pack_abandoned); an operator
// does not cancel one, and nobody abandons one of another executor's.
func TestAnOutputGoneBeforeItWasPackedIsAbandoned(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	insertPacked(t, store, "obj_out", "executor", "d-scratch", "D:/kairo", strings.Repeat("ab", 32))
	if _, err := store.testExec(`UPDATE data_objects SET state='packing',pack_path=NULL WHERE id='obj_out'`); err != nil {
		t.Fatal(err)
	}
	if err := store.CancelImport(ctx, "obj_out", "alice"); !errors.Is(err, data.ErrNotAbandonable) {
		t.Fatalf("an operator cancelled an output: %v", err)
	}
	if err := store.AbandonPack(ctx, "other", "obj_out", "gone"); !errors.Is(err, data.ErrNotAbandonable) {
		t.Fatalf("another executor abandoned it: %v", err)
	}
	if err := store.AbandonPack(ctx, "executor", "obj_out", "the directory to pack is gone"); err != nil {
		t.Fatal(err)
	}
	var state, source string
	if err := store.db.QueryRowContext(ctx, `SELECT state,source_state FROM data_objects WHERE id='obj_out'`).Scan(&state, &source); err != nil || state != "abandoned" || source != data.SourceDeleted {
		t.Fatalf("abandoned: %s %s %v", state, source, err)
	}
	if n := eventCount(t, store, "pack_abandoned"); n != 1 {
		t.Fatalf("%d pack_abandoned events", n)
	}
}

// A store being moved waits for the objects being packed there, and the
// packs of an output or a scratch at its old root are still handed out (to
// be abandoned if their directory is gone): abandoned, the move waits no
// more for them.
func TestAGonePackOfAStoreBeingMovedIsHandedOutAndFreesTheMove(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	addTestDisk(t, store, "node", "E:")
	ctx := context.Background()
	scratch := machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"}
	declareTestStore(t, store, scratch)
	insertPacked(t, store, "obj_out", "executor", "d-scratch", "D:/kairo", strings.Repeat("ab", 32))
	if _, err := store.testExec(`UPDATE data_objects SET state='packing',pack_path=NULL,source_path='D:/kairo/outputs/obj_out' WHERE id='obj_out'`); err != nil {
		t.Fatal(err)
	}
	moving := scratch
	moving.Root, moving.Filesystem, moving.MovedFrom = "E:/_kairo-d", "E:", "D:/kairo"
	declareTestStore(t, store, moving)
	if s := storeOf(t, store, "d-scratch"); !strings.Contains(s.MoveWait, "being packed") {
		t.Fatalf("the move does not wait for the pack: %q", s.MoveWait)
	}
	orders, err := store.PacksToMake(ctx, "executor")
	if err != nil || len(orders) != 1 || orders[0].ObjectID != "obj_out" || orders[0].Root != "D:/kairo" {
		t.Fatalf("orders while moved %+v %v", orders, err)
	}
	if err := store.AbandonPack(ctx, "executor", "obj_out", "the directory to pack is gone"); err != nil {
		t.Fatal(err)
	}
	if s := storeOf(t, store, "d-scratch"); s.MoveWait != "" {
		t.Fatalf("the move still waits: %q", s.MoveWait)
	}
	// a temporal output there being packed for a move to another node: the
	// move waits for that pack too, which is handed out (pve0, 2026-11-29)
	insertPacked(t, store, "obj_tmp", "executor", "d-scratch", "D:/kairo", strings.Repeat("cd", 32))
	if _, err := store.testExec(`UPDATE data_objects SET lifecycle='temporal',source_state='present',transfer_state='packing',source_path='D:/kairo/outputs/obj_tmp' WHERE id='obj_tmp'`); err != nil {
		t.Fatal(err)
	}
	if s := storeOf(t, store, "d-scratch"); !strings.Contains(s.MoveWait, "packed for transfer") {
		t.Fatalf("the move does not wait for the transfer pack: %q", s.MoveWait)
	}
	orders, err = store.PacksToMake(ctx, "executor")
	if err != nil || len(orders) != 1 || orders[0].ObjectID != "obj_tmp" || !orders[0].Transfer || orders[0].Root != "D:/kairo" {
		t.Fatalf("transfer orders while moved %+v %v", orders, err)
	}
}
