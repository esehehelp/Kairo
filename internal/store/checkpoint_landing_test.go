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

type wentOn struct {
	store                               *Store
	rerun, output, earlier, head, later string
	runID, command                      string
}

func landsSnapshots(t *testing.T, store *Store) {
	t.Helper()
	if err := store.UpsertExecutor(context.Background(), Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{"environment":"wsl2","pack_addr":"192.0.2.1:7475"}`), Enabled: true,
		SnapshotChains: true, SnapshotLandings: true}); err != nil {
		t.Fatal(err)
	}
}

func checkpointThenOn(t *testing.T, kind string, before func(w *wentOn)) *wentOn {
	t.Helper()
	store := landingFixture(t)
	ctx := context.Background()
	w := &wentOn{store: store}
	first := reserveOn(t, store, "executor")
	w.runID = first.RunID
	epoch := first.Lease.CoordinationEpoch
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: epoch, RunID: w.runID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + w.runID}); err != nil {
		t.Fatal(err)
	}
	if err := store.ActivateLaunch(ctx, first.Attempt.ID, first.Lease.ID, epoch, first.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	asked, err := store.CheckpointTask(ctx, "moves", "train", "tester")
	if err != nil || len(asked.Commands) != 1 {
		t.Fatalf("checkpoint: %+v %v", asked, err)
	}
	w.command = asked.Commands[0]
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, first.Attempt.ID, first.Lease.ID, epoch, w.command, phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, first.Attempt.ID, first.Lease.ID, epoch, w.command, "checkpointed", json.RawMessage(`{"continuation_ref":"/kairo/output/ckpt/step-7"}`)); err != nil {
		t.Fatal(err)
	}
	snapshot := func(id string, seq string, created string) {
		t.Helper()
		insertPacked(t, store, id, "executor", "a-scratch", "D:/kairo", strings.Repeat("ef", 32))
		if _, err := store.testExec(`UPDATE data_objects SET kind='run-snapshot',source_id=$1,name=$2,project_scope_id=$3,lifecycle='durable',present_listed=TRUE,created_at=$4 WHERE id=$5`,
			w.runID+"~"+seq, "run-snapshots/"+w.runID+"~"+seq, first.Execution.ProjectScopeID, created, id); err != nil {
			t.Fatal(err)
		}
	}
	w.earlier, w.head = "obj_snap_periodic", "obj_snap_checkpoint"
	snapshot(w.earlier, "1", "2026-11-06T01:00:00Z")
	snapshot(w.head, "2", "2026-11-06T02:00:00Z")
	if _, err = store.testExec(`UPDATE data_objects SET checkpoint_command_id=$1 WHERE id=$2`, w.command, w.head); err != nil {
		t.Fatal(err)
	}
	asked, err = store.CheckpointTask(ctx, "moves", "train", "tester")
	if err != nil || len(asked.Commands) != 1 {
		t.Fatalf("a later checkpoint: %+v %v", asked, err)
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, first.Attempt.ID, first.Lease.ID, epoch, asked.Commands[0], phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, first.Attempt.ID, first.Lease.ID, epoch, asked.Commands[0], "checkpointed", json.RawMessage(`{"continuation_ref":"/kairo/output/ckpt/step-9"}`)); err != nil {
		t.Fatal(err)
	}
	w.later = "obj_snap_later"
	snapshot(w.later, "3", "2026-11-06T03:00:00Z")
	if _, err = store.testExec(`UPDATE data_objects SET checkpoint_command_id=$1,pack_sha256=$2 WHERE id=$3`, asked.Commands[0], strings.Repeat("99", 32), w.later); err != nil {
		t.Fatal(err)
	}
	if kind == "suspend" {
		if _, err = store.testExec(`UPDATE commands SET kind='suspend',origin='scope_pause' WHERE id=$1`, w.command); err != nil {
			t.Fatal(err)
		}
	}
	finishLaunch(t, store, first, 1)
	if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	orders, err := store.PacksToMake(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range orders {
		if o.Kind == data.ObjectOutput && o.SourceID == w.runID {
			w.output = o.ObjectID
		}
	}
	if w.output == "" {
		t.Fatalf("orders %+v", orders)
	}
	if err = store.RecordPack(ctx, data.PackMade{ObjectID: w.output, ExecutorID: "executor", PackPath: "D:/kairo/packs/" + w.output + ".tar.zst", ManifestPath: "D:/kairo/packs/" + w.output + ".tar.zst.files.tsv",
		PackBytes: 10, ContentBytes: 20, Files: 2, PackSHA256: strings.Repeat("ab", 32), ManifestSHA256: strings.Repeat("cd", 32)}); err != nil {
		t.Fatal(err)
	}
	if before != nil {
		before(w)
	}
	scope := taskScopeID(t, store, "moves", "training", "train")
	if _, err = store.PauseScope(ctx, scope, "tester", "pause-before-rerun"); err != nil {
		t.Fatal(err)
	}
	if _, err = store.RerunTaskWith(ctx, "moves", "train", "tester", "from-7", RerunOptions{FromCheckpoint: w.command}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.ResumeScope(ctx, scope, "tester"); err != nil {
		t.Fatal(err)
	}
	if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if err = store.db.QueryRow(`SELECT id FROM execution_requests WHERE state='waiting' AND input_checkpoint_command_id=$1`, w.command).Scan(&w.rerun); err != nil {
		t.Fatal(err)
	}
	return w
}

func landingProblem(t *testing.T, store *Store, executionID string) string {
	t.Helper()
	var problem string
	if err := store.db.QueryRow(`SELECT COALESCE(problem,'') FROM output_landings WHERE execution_id=$1`, executionID).Scan(&problem); err != nil {
		t.Fatal(err)
	}
	return problem
}

func TestARerunFromACheckpointItsRunWentOnFromLandsTheCheckpointsSnapshots(t *testing.T) {
	w := checkpointThenOn(t, "checkpoint", nil)
	store, ctx := w.store, context.Background()
	if state, _, _, _ := landingState(t, store, w.rerun); state != data.LandingWaiting || !strings.Contains(landingProblem(t, store, w.rerun), "cannot land a checkpoint's snapshots yet") {
		t.Fatalf("landing on an agent that cannot land snapshots: %s %q", state, landingProblem(t, store, w.rerun))
	}
	observeGPU(t, store, "gpu-0")
	if got := reserveOn(t, store, "executor"); got != nil {
		t.Fatal("the rerun launched on its run's last output, not the state at its checkpoint")
	}
	if reason, detail := waitOf(t, store, w.rerun); reason != "output_moving" || !strings.Contains(detail, "cannot land a checkpoint's snapshots yet") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	if _, err := store.testExec(`UPDATE output_landings SET created_at=$1 WHERE execution_id=$2`, time.Now().UTC().Add(-5*time.Hour).Format(time.RFC3339Nano), w.rerun); err != nil {
		t.Fatal(err)
	}
	landsSnapshots(t, store)
	for range 2 {
		if err := store.ReconcileOutputLandings(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if state, _, _, objectID := landingState(t, store, w.rerun); state != data.LandingBringing || objectID != w.head {
		t.Fatalf("a landing that waited hours for its agent, once brought: %s %s %q", state, objectID, landingProblem(t, store, w.rerun))
	}
	if _, err := store.testExec(`UPDATE executors SET snapshot_landings=false WHERE id='executor'`); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	var tries int
	if err := store.db.QueryRow(`SELECT tries FROM output_landings WHERE execution_id=$1`, w.rerun).Scan(&tries); err != nil {
		t.Fatal(err)
	}
	if state, _, _, objectID := landingState(t, store, w.rerun); state != data.LandingWaiting || objectID != "" || tries != 0 || !strings.Contains(landingProblem(t, store, w.rerun), "no longer lands") {
		t.Fatalf("its agent no longer landing snapshots: %s %s, %d tries, %q", state, objectID, tries, landingProblem(t, store, w.rerun))
	}
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	if state, _, _, _ := landingState(t, store, w.rerun); state != data.LandingWaiting || !strings.Contains(landingProblem(t, store, w.rerun), "cannot land a checkpoint's snapshots yet") {
		t.Fatalf("waiting for its agent again: %s %q", state, landingProblem(t, store, w.rerun))
	}
	landsSnapshots(t, store)
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	var bytes int64
	if err := store.db.QueryRow(`SELECT bytes FROM output_landings WHERE execution_id=$1`, w.rerun).Scan(&bytes); err != nil {
		t.Fatal(err)
	}
	if state, node, storeID, objectID := landingState(t, store, w.rerun); state != data.LandingBringing || node != "node" || storeID != "a-scratch" || objectID != w.head || bytes != 220 {
		t.Fatalf("landing %s %s %s %s, %d bytes", state, node, storeID, objectID, bytes)
	}
	spec := storesSpec(
		machine.Store{ID: "a-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "b-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
		machine.Store{ID: "z-durable", Class: machine.StoreDurable, Node: "node2", Root: "/srv/durable", Filesystem: "/"},
	)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "node2"})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted' WHERE id=$1`, w.earlier); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at) VALUES($1,'z-durable','exec2','/srv/durable','202611','verified',$2,$2,$2)`, w.earlier, now()); err != nil {
		t.Fatal(err)
	}
	fetches, err := store.FetchesToMake(ctx, "executor")
	if err != nil || len(fetches) != 1 {
		t.Fatalf("fetches %+v %v", fetches, err)
	}
	f := fetches[0]
	if f.RunID != w.rerun || f.ObjectID != w.head || !f.PresentListed || len(f.Chain) != 1 || !f.Source.Local || f.PackSHA256 != strings.Repeat("ef", 32) {
		t.Fatalf("fetch %+v", f)
	}
	part := f.Chain[0]
	if part.ObjectID != w.earlier || part.Source.Local || part.Source.StoreID != "z-durable" || part.Source.Addr != "192.0.2.2:7475" || !strings.HasPrefix(part.Source.Token, "kairo_fetch_") {
		t.Fatalf("chain part %+v", part)
	}
	if read, err := store.AuthorizePackRead(ctx, "node2", w.earlier, part.Source.Token); err != nil || read.StoreID != "z-durable" || read.Root != "/srv/durable" || read.Month != "202611" {
		t.Fatalf("the part read %+v %v", read, err)
	}
	if _, err := store.AuthorizePackRead(ctx, "node2", w.head, part.Source.Token); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a part's token reads the head: %v", err)
	}
	if err = store.RecordFetch(ctx, data.FetchMade{ObjectID: w.head, StoreID: "a-scratch", ExecutorID: "executor", Path: "D:/kairo/outputs/" + w.rerun, Bytes: 20, RunID: w.rerun}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AuthorizePackRead(ctx, "node2", w.earlier, part.Source.Token); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a part's token reads once landed: %v", err)
	}
	if state, _, _, _ := landingState(t, store, w.rerun); state != data.LandingDone {
		t.Fatalf("landing %s", state)
	}
	observeGPU(t, store, "gpu-0")
	if next := reserveOn(t, store, "executor"); next == nil || next.Execution.ID != w.rerun || next.Store != "a-scratch" {
		t.Fatalf("rerun launch %+v", next)
	}
}

func TestARerunFromASuspendLandsItsRunsOutputAsTheStateItStoppedAt(t *testing.T) {
	w := checkpointThenOn(t, "suspend", func(w *wentOn) { landsSnapshots(t, w.store) })
	if state, _, _, objectID := landingState(t, w.store, w.rerun); state != data.LandingBringing || objectID != w.output {
		t.Fatalf("landing %s %s, want the output %s", state, objectID, w.output)
	}
	fetches, err := w.store.FetchesToMake(context.Background(), "executor")
	if err != nil || len(fetches) != 1 || fetches[0].ObjectID != w.output || fetches[0].PresentListed || len(fetches[0].Chain) != 0 {
		t.Fatalf("fetches %+v %v", fetches, err)
	}
}

func TestARerunFromACheckpointWhoseSnapshotCannotBeHadWaitsWithTheCause(t *testing.T) {
	t.Run("being packed", func(t *testing.T) {
		w := checkpointThenOn(t, "checkpoint", func(w *wentOn) {
			landsSnapshots(t, w.store)
			if _, err := w.store.testExec(`UPDATE data_objects SET state='packing' WHERE id=$1`, w.head); err != nil {
				t.Fatal(err)
			}
		})
		if state, _, _, _ := landingState(t, w.store, w.rerun); state != data.LandingWaiting || !strings.Contains(landingProblem(t, w.store, w.rerun), "is being packed") {
			t.Fatalf("landing %s %q", state, landingProblem(t, w.store, w.rerun))
		}
		observeGPU(t, w.store, "gpu-0")
		if got := reserveOn(t, w.store, "executor"); got != nil {
			t.Fatal("launched before its checkpoint's snapshot was packed")
		}
		if reason, detail := waitOf(t, w.store, w.rerun); reason != "output_moving" || !strings.Contains(detail, "is being packed") {
			t.Fatalf("wait %s %s", reason, detail)
		}
	})
	t.Run("dropped while being brought", func(t *testing.T) {
		w := checkpointThenOn(t, "checkpoint", func(w *wentOn) { landsSnapshots(t, w.store) })
		if state, _, _, objectID := landingState(t, w.store, w.rerun); state != data.LandingBringing || objectID != w.head {
			t.Fatalf("landing %s %s", state, objectID)
		}
		if _, err := w.store.testExec(`UPDATE data_objects SET lifecycle='temporal',dropped_at=$1 WHERE id=$2`, now(), w.earlier); err != nil {
			t.Fatal(err)
		}
		if err := w.store.ReconcileOutputLandings(context.Background()); err != nil {
			t.Fatal(err)
		}
		problem := landingProblem(t, w.store, w.rerun)
		if state, _, _, _ := landingState(t, w.store, w.rerun); state != data.LandingFailed || !strings.Contains(problem, "cannot be put together") || !strings.Contains(problem, "while it was being brought") {
			t.Fatalf("landing %s %q", state, problem)
		}
		var retry *string
		if err := w.store.db.QueryRow(`SELECT retry_at FROM output_landings WHERE execution_id=$1`, w.rerun).Scan(&retry); err != nil || retry != nil {
			t.Fatalf("a landing whose chain is gone tried again at %v %v", retry, err)
		}
	})
	for name, gone := range map[string]struct{ which, want string }{
		"its snapshot dropped":        {"head", "was dropped at"},
		"an earlier snapshot dropped": {"earlier", "cannot be put together"},
	} {
		t.Run(name, func(t *testing.T) {
			w := checkpointThenOn(t, "checkpoint", func(w *wentOn) {
				landsSnapshots(t, w.store)
				id := w.head
				if gone.which == "earlier" {
					id = w.earlier
				}
				if _, err := w.store.testExec(`UPDATE data_objects SET lifecycle='temporal',dropped_at=$1 WHERE id=$2`, now(), id); err != nil {
					t.Fatal(err)
				}
			})
			problem := landingProblem(t, w.store, w.rerun)
			if state, _, _, _ := landingState(t, w.store, w.rerun); state != data.LandingFailed || !strings.Contains(problem, gone.want) || !strings.Contains(problem, "went on after the checkpoint") {
				t.Fatalf("landing %s %q", state, problem)
			}
			observeGPU(t, w.store, "gpu-0")
			if got := reserveOn(t, w.store, "executor"); got != nil {
				t.Fatal("launched on its run's last output, which is not the state at its checkpoint")
			}
			if reason, detail := waitOf(t, w.store, w.rerun); reason != "output_unavailable" || !strings.Contains(detail, gone.want) {
				t.Fatalf("wait %s %s", reason, detail)
			}
			if fetches, err := w.store.FetchesToMake(context.Background(), "executor"); err != nil || len(fetches) != 0 {
				t.Fatalf("fetches %+v %v", fetches, err)
			}
		})
	}
}
