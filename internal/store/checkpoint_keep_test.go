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

func TestATaskKeepsItsLastCheckpointsAndTheOthersAreRemovedFromItsRun(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "durable-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "E:/kairo", Filesystem: "D:"},
	)
	manifest := strings.Replace(orchestrationManifest(), "preemptible = true\n", "preemptible = true\ncheckpoint_keep_last = 2\ncheckpoint_interval = \"10m\"\n", 1)
	if _, err := store.ApplyProject(ctx, projectSpec(t, manifest)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, launchNext(t, store), 0)
	projectTasks(t, store, "orchestrated")
	train := launchNext(t, store)
	attempt, lease, epoch, run := train.Attempt.ID, train.Lease.ID, train.Lease.CoordinationEpoch, train.RunID
	runDir := "D:/kairo/outputs/" + run
	if _, err := store.testExec(`INSERT INTO run_outputs(run_id,store_id,executor_id,root,path,state,last_attempt_id,created_at,updated_at) VALUES($1,'d-scratch','executor','D:/kairo',$2,'active',$3,$4,$4)`,
		run, runDir, attempt, now()); err != nil {
		t.Fatal(err)
	}
	publish := func(ref string) string {
		t.Helper()
		asked, err := store.CheckpointTask(ctx, "orchestrated", "train", "tester")
		if err != nil || len(asked.Commands) != 1 {
			t.Fatalf("checkpoint: %+v %v", asked, err)
		}
		body, _ := json.Marshal(map[string]string{"continuation_ref": ref})
		if err := store.AckCommand(ctx, attempt, lease, epoch, asked.Commands[0], "checkpointed", body); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
		return asked.Commands[0]
	}
	outside := publish("E:/elsewhere/step_0.pt")
	first := publish("/kairo/output/ckpt/step_1")
	second := publish(runDir + "/ckpt/step_2")
	third := publish("/kairo/output/ckpt/step_3")
	again := publish("/kairo/output/ckpt/step_3")
	newest := publish("/kairo/output/ckpt/step_5")

	if _, err := store.testExec(`UPDATE execution_requests SET input_checkpoint_command_id=$1 WHERE id=$2`, first, train.Execution.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.DropCheckpoints(ctx); err != nil {
		t.Fatal(err)
	}
	dropped := func(command string) string {
		t.Helper()
		var reason *string
		if err := store.db.QueryRowContext(ctx, `SELECT drop_reason FROM commands WHERE id=$1`, command).Scan(&reason); err != nil {
			t.Fatal(err)
		}
		if reason == nil {
			return ""
		}
		return *reason
	}
	if why := dropped(first); why != "" {
		t.Fatalf("a checkpoint a running execution goes on from dropped: %s", why)
	}
	if why := dropped(outside); !strings.Contains(why, "checkpoint_keep_last = 2") || !strings.Contains(why, "outside the run's output directory") {
		t.Fatalf("outside: %q", why)
	}
	if why := dropped(third); !strings.Contains(why, "also a kept checkpoint's") {
		t.Fatalf("a file a kept checkpoint names too: %q", why)
	}
	for _, kept := range []string{again, newest} {
		if why := dropped(kept); why != "" {
			t.Fatalf("one of the last two dropped: %s", why)
		}
	}
	if _, err := store.testExec(`UPDATE execution_requests SET input_checkpoint_command_id=NULL WHERE id=$1`, train.Execution.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	for _, c := range []string{first, second} {
		if why := dropped(c); !strings.HasPrefix(why, "checkpoint_keep_last = 2: the newer checkpoints are kept") {
			t.Fatalf("%s: %q", c, why)
		}
	}
	removals, err := store.CheckpointRemovalsToMake(ctx, "executor")
	if err != nil || len(removals) != 2 {
		t.Fatalf("removals %+v %v", removals, err)
	}
	files := map[string]string{}
	for _, r := range removals {
		if r.RunID != run || r.StoreID != "d-scratch" || r.Root != "D:/kairo" || r.Claimed {
			t.Fatalf("removal %+v", r)
		}
		files[r.CommandID] = r.File
	}
	if files[first] != "ckpt/step_1" || files[second] != "ckpt/step_2" {
		t.Fatalf("files %v", files)
	}
	if other, err := store.CheckpointRemovalsToMake(ctx, "durable-exec"); err != nil || len(other) != 0 {
		t.Fatalf("removals for an executor not holding the run: %+v %v", other, err)
	}
	settle := func(command, state string, bytes int64) error {
		return store.SettleCheckpointRemoval(ctx, data.CheckpointRemovalSettled{CommandID: command, RunID: run, StoreID: "d-scratch", ExecutorID: "executor", State: state, Bytes: bytes})
	}
	if err := settle(first, data.RemovalRemoved, 100); !errors.Is(err, data.ErrRemovalRefused) {
		t.Fatalf("removed before it was claimed: %v", err)
	}
	if err := store.SettleCheckpointRemoval(ctx, data.CheckpointRemovalSettled{CommandID: first, RunID: run, StoreID: "d-scratch", ExecutorID: "durable-exec", State: data.RemovalRemoving}); !errors.Is(err, data.ErrRemovalRefused) {
		t.Fatalf("claimed by another executor: %v", err)
	}
	for _, step := range []struct {
		state string
		bytes int64
	}{{data.RemovalRemoving, 0}, {data.RemovalRemoving, 0}, {data.RemovalRemoved, 100}, {data.RemovalRemoved, 100}} {
		if err := settle(first, step.state, step.bytes); err != nil {
			t.Fatalf("%s: %v", step.state, err)
		}
	}
	if err := settle(second, data.RemovalRemoving, 0); err != nil {
		t.Fatal(err)
	}

	sha := strings.Repeat("ab", 32)
	snapshot := func(id string, seq string) {
		t.Helper()
		insertPacked(t, store, id, "executor", "d-scratch", "D:/kairo", sha)
		if _, err := store.testExec(`UPDATE data_objects SET kind='run-snapshot',source_id=$2 WHERE id=$1`, id, run+"~"+seq); err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
			VALUES($1,'e-durable','durable-exec','E:/kairo','202612','verified',$2,$2,$2)`, id, now()); err != nil {
			t.Fatal(err)
		}
	}
	snapshot("obj_s1", "1")
	snapshot("obj_s2", "2")
	snapshot("obj_s10", "10")
	checks := func() map[string]*data.CoverCheck {
		t.Helper()
		orders, err := store.CopiesToMake(ctx, "durable-exec")
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]*data.CoverCheck{}
		for _, o := range orders {
			if o.CoveredBy != nil {
				out[o.ObjectID] = o.CoveredBy
			}
		}
		return out
	}
	got := checks()
	if len(got) != 3 || got["obj_s1"].OutputID != "" || strings.Join(got["obj_s1"].Dropped, ",") != "ckpt/step_1" {
		t.Fatalf("checks %+v", got)
	}
	if later := got["obj_s2"].Later; len(later) != 1 || later[0].ObjectID != "obj_s10" || later[0].Month != "202612" || later[0].ManifestSHA256 != sha {
		t.Fatalf("snapshot 2 checked against %+v", later)
	}
	if len(got["obj_s1"].Later) != 2 || got["obj_s1"].Later[0].ObjectID != "obj_s2" || len(got["obj_s10"].Later) != 0 {
		t.Fatalf("later %+v %+v", got["obj_s1"].Later, got["obj_s10"].Later)
	}
	if err := store.RecordSupersession(ctx, "executor", "obj_s1", "e-durable", []string{"obj_s2"}, 1, true); !errors.Is(err, data.ErrCoverageRefused) {
		t.Fatalf("a report from an executor not serving the store: %v", err)
	}
	if err := store.RecordSupersession(ctx, "durable-exec", "obj_s1", "e-durable", []string{"obj_s2", "obj_none"}, 1, true); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordSupersession(ctx, "durable-exec", "obj_s10", "e-durable", nil, 1, false); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordSupersession(ctx, "durable-exec", "obj_s2", "e-durable", []string{"obj_s10"}, 1, true); err != nil {
		t.Fatal(err)
	}
	gone := func(id string) bool {
		t.Helper()
		var dropped bool
		if err := store.db.QueryRowContext(ctx, `SELECT dropped_at IS NOT NULL FROM data_objects WHERE id=$1`, id).Scan(&dropped); err != nil {
			t.Fatal(err)
		}
		return dropped
	}
	if gone("obj_s1") || !gone("obj_s2") || gone("obj_s10") {
		t.Fatalf("dropped: s1 %v (named a snapshot that is not there), s2 %v, s10 %v", gone("obj_s1"), gone("obj_s2"), gone("obj_s10"))
	}
	if got = checks(); len(got) != 0 {
		t.Fatalf("checked again with no newer removal: %+v", got)
	}
	snapshot("obj_w20", "20")
	snapshot("obj_w21", "21")
	snapshot("obj_w23", "23")
	if _, err := store.testExec(`UPDATE data_objects SET checkpoint_command_id='cmd_kept' WHERE id='obj_w21'`); err != nil {
		t.Fatal(err)
	}
	got = checks()
	if later := got["obj_w20"]; later == nil || len(later.Later) != 1 || later.Later[0].ObjectID != "obj_w21" {
		t.Fatalf("a snapshot before a kept checkpoint's checked past it: %+v", later)
	}
	if later := got["obj_w21"]; later == nil || len(later.Later) != 0 {
		t.Fatalf("a kept checkpoint's snapshot checked against later ones: %+v", later)
	}
	for _, c := range []struct{ id, by string }{{"obj_w20", "obj_w23"}, {"obj_w21", "obj_w23"}} {
		if err := store.RecordSupersession(ctx, "durable-exec", c.id, "e-durable", []string{c.by}, 1, true); err != nil {
			t.Fatal(err)
		}
		if gone(c.id) {
			t.Fatalf("%s dropped as covered by %s, past the kept checkpoint's snapshot", c.id, c.by)
		}
	}
	if err := store.RecordSupersession(ctx, "durable-exec", "obj_w20", "e-durable", []string{"obj_w21"}, 1, true); err != nil {
		t.Fatal(err)
	}
	if !gone("obj_w20") {
		t.Fatal("a snapshot covered up to the kept checkpoint's snapshot not dropped")
	}
	if _, err := store.testExec(`UPDATE data_objects SET lifecycle='temporal',dropped_at=$1 WHERE id IN('obj_w21','obj_w23')`, now()); err != nil {
		t.Fatal(err)
	}

	if _, err := store.testExec(`UPDATE commands SET created_at='2026-01-01T00:00:00Z'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE attempts SET started_at=$1 WHERE id=$2`, time.Now().Add(-20*time.Minute).UTC().Format(time.RFC3339Nano), attempt); err != nil {
		t.Fatal(err)
	}
	asked, err := store.RequestDueCheckpoints(ctx, 0)
	if err != nil || len(asked) != 1 {
		t.Fatalf("the task's own interval not followed: %v %v", asked, err)
	}
	var reason string
	if err := store.db.QueryRowContext(ctx, `SELECT reason FROM commands WHERE id=$1`, asked[0]).Scan(&reason); err != nil || !strings.Contains(reason, "no checkpoint for 10m0s") {
		t.Fatalf("reason %q %v", reason, err)
	}
	if err := store.AckCommand(ctx, attempt, lease, epoch, asked[0], "checkpointed", json.RawMessage(`{"continuation_ref":"/kairo/output/ckpt/step_6"}`)); err != nil {
		t.Fatal(err)
	}
	if err := store.DropCheckpoints(ctx); err != nil {
		t.Fatal(err)
	}
	if why := dropped(again); why == "" {
		t.Fatal("the third newest kept")
	}
	if removals, err = store.CheckpointRemovalsToMake(ctx, "executor"); err != nil || len(removals) != 2 {
		t.Fatalf("removals %+v %v", removals, err)
	}

	finishLaunch(t, store, train, 0)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	outputOrdered := func() bool {
		t.Helper()
		orders, err := store.PacksToMake(ctx, "executor")
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range orders {
			if o.Kind == data.ObjectOutput && o.SourceID == run {
				return true
			}
		}
		return false
	}
	if outputOrdered() {
		t.Fatal("the output packed while a checkpoint is being removed from it")
	}
	var state, problem string
	if err := store.db.QueryRowContext(ctx, `SELECT state,COALESCE(problem,'') FROM checkpoint_removals WHERE command_id=$1`, again).Scan(&state, &problem); err != nil || state != data.RemovalKept || !strings.Contains(problem, "the run ended") {
		t.Fatalf("a removal not begun when the run ended: %s %q %v", state, problem, err)
	}
	if err := settle(again, data.RemovalRemoving, 0); !errors.Is(err, data.ErrRemovalRefused) {
		t.Fatalf("claimed once kept: %v", err)
	}
	if err := settle(second, data.RemovalRemoved, 50); err != nil {
		t.Fatal(err)
	}
	if !outputOrdered() {
		t.Fatal("the output not packed once its removals settled")
	}
	if got = checks(); len(got) != 2 || strings.Join(got["obj_s1"].Dropped, ",") != "ckpt/step_1,ckpt/step_2" || got["obj_s10"] == nil {
		t.Fatalf("not checked again once another checkpoint was removed: %+v", got)
	}

	if _, err := store.RerunTaskWith(ctx, "orchestrated", "train", "tester", "rerun-1", RerunOptions{FromCheckpoint: first}); err == nil || !strings.Contains(err.Error(), "was dropped") {
		t.Fatalf("rerun from a dropped checkpoint: %v", err)
	}
	detail, err := store.GetTaskDetail(ctx, "orchestrated", "train")
	if err != nil {
		t.Fatal(err)
	}
	marked := 0
	for _, e := range detail.Executions {
		for _, a := range e.Attempts {
			for _, cp := range a.Checkpoints {
				if cp.DroppedAt != "" {
					marked++
				}
			}
		}
	}
	if marked != 5 {
		t.Fatalf("%d checkpoints shown dropped", marked)
	}
}
