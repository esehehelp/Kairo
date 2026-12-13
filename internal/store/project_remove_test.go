package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"kairo/internal/store/data"
)

func TestAProjectIsRemovedOnceTheCopiesOfItsDataAreDeleted(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	for _, m := range []string{
		mergeManifest("gone", [2]string{"hold", "hold"}, [2]string{"other", "data"}),
		mergeManifest("stays", [2]string{"kept", "data"}),
	} {
		if _, err := store.ApplyProject(ctx, projectSpec(t, m)); err != nil {
			t.Fatal(err)
		}
	}
	queue, err := store.GetScopeByPath(ctx, ScopePath{Project: "gone", Queue: "data"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.PauseScope(ctx, queue.Queue.ID, "tester", "pause-gone-data"); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "gone", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "tasks not ended") {
		t.Fatalf("a project with tasks waiting: %v", err)
	}
	for _, task := range []string{"hold", "other"} {
		if _, err := store.CancelTask(ctx, "gone", task, "tester", false); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"obj_copied", "obj_bare"} {
		if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,name,delete_source,created_at,updated_at)
			SELECT $1,'import',$1,'s','executor','/r','/p/'||$1,id,'packed',$1,TRUE,'2026-11-26','2026-11-26' FROM coordination_scopes WHERE kind='project' AND external_key='gone'`, id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`UPDATE data_objects SET state='packing' WHERE id='obj_bare'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "gone", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "obj_bare is being packed") {
		t.Fatalf("a project with data being packed: %v", err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET state='packed' WHERE id='obj_bare'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at)
		VALUES('obj_copied','e-durable','executor','E:/kairo','202611','copying',$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "gone", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "obj_copied is being copied") {
		t.Fatalf("a project with data being copied: %v", err)
	}
	if _, err := store.testExec(`UPDATE object_copies SET state='verified',verified_at=updated_at WHERE object_id='obj_copied'`); err != nil {
		t.Fatal(err)
	}
	dry, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "gone", Actor: "tester", DryRun: true})
	if err != nil || dry.Removed || dry.Dropped != 1 || dry.Waiting != 1 || dry.Tasks != 2 || dry.Objects != 2 || !dry.DryRun {
		t.Fatalf("dry run %+v %v", dry, err)
	}
	var dropped, removals int
	count := func() {
		t.Helper()
		if err := store.db.QueryRow(`SELECT (SELECT COUNT(*) FROM data_objects WHERE dropped_at IS NOT NULL),(SELECT COUNT(*) FROM project_removals)`).Scan(&dropped, &removals); err != nil {
			t.Fatal(err)
		}
	}
	if count(); dropped != 0 || removals != 0 {
		t.Fatalf("a dry run dropped %d objects and asked %d removals", dropped, removals)
	}
	got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "gone", Actor: "tester"})
	if err != nil || got.Removed || got.Dropped != 1 || got.Waiting != 1 {
		t.Fatalf("removal %+v %v", got, err)
	}
	if count(); dropped != 1 || removals != 1 {
		t.Fatalf("the removal dropped %d objects and asked %d removals", dropped, removals)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, mergeManifest("gone", [2]string{"more", "data"}))); !errors.Is(err, ErrProjectRemoving) {
		t.Fatalf("an apply to a project being removed: %v", err)
	}
	if _, err := store.RerunTask(ctx, "gone", "hold", "tester", "rerun-hold"); !errors.Is(err, ErrProjectRemoving) {
		t.Fatalf("a rerun in a project being removed: %v", err)
	}
	if _, _, err := store.SubmitExecution(ctx, ExecutionSpec{ClientRequestID: "late", Scope: ScopePath{Project: "gone", Queue: "data", Task: "late"},
		Argv: []string{"run"}, CWD: "/w", ExecutorSelector: json.RawMessage(`{"labels":{}}`)}); !errors.Is(err, ErrProjectRemoving) {
		t.Fatalf("an execution submitted to a project being removed: %v", err)
	}
	for _, m := range []MergeRequest{{From: "stays", Into: "gone"}, {From: "gone", Into: "stays"}} {
		if _, err := store.MergeProject(ctx, m); !errors.Is(err, ErrProjectRemoving) {
			t.Fatalf("a merge of %s into %s while gone is being removed: %v", m.From, m.Into, err)
		}
	}
	again, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "gone", Actor: "tester"})
	if err != nil || again.Removed || again.Dropped != 0 || again.Waiting != 1 {
		t.Fatalf("removed again while waiting %+v %v", again, err)
	}
	if removed, err := store.FinishProjectRemovals(ctx); err != nil || len(removed) != 0 {
		t.Fatalf("removed with a copy left: %v %v", removed, err)
	}
	if _, err := store.testExec(`DELETE FROM object_copies WHERE object_id='obj_copied'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='kept' WHERE id='obj_copied'`); err != nil {
		t.Fatal(err)
	}
	if removed, err := store.FinishProjectRemovals(ctx); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "obj_copied keeps its source directory") || len(removed) != 0 {
		t.Fatalf("removed while it keeps a source directory: %v %v", removed, err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted' WHERE id='obj_copied'`); err != nil {
		t.Fatal(err)
	}
	if removed, err := store.FinishProjectRemovals(ctx); err != nil || !slices.Equal(removed, []string{"gone"}) {
		t.Fatalf("removed once its copies are deleted: %v %v", removed, err)
	}
	if _, err := store.GetProjectStatus(ctx, "gone"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("the removed project: %v", err)
	}
	var scopes, objects int
	if err := store.db.QueryRow(`SELECT (SELECT COUNT(*) FROM coordination_scopes WHERE external_key IN('gone','hold','other') OR kind='queue' AND external_key='hold'),
		(SELECT COUNT(*) FROM data_objects WHERE id IN('obj_copied','obj_bare'))`).Scan(&scopes, &objects); err != nil || scopes != 0 || objects != 0 {
		t.Fatalf("left of the removed project: %d scopes, %d objects, %v", scopes, objects, err)
	}
	if count(); removals != 0 {
		t.Fatalf("%d removals left", removals)
	}
	if status, err := store.GetProjectStatus(ctx, "stays"); err != nil || len(status.Tasks) != 1 {
		t.Fatalf("the other project: %+v %v", status, err)
	}
	applied, err := store.ApplyProject(ctx, projectSpec(t, mergeManifest("elsewhere", [2]string{"hold", "hold"})))
	if err != nil || len(applied.Created) != 1 {
		t.Fatalf("a task of a removed project's name declared again: %+v %v", applied, err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "gone"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("removed twice: %v", err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: ControlProject}); !errors.Is(err, ErrProjectRemovalRefused) {
		t.Fatalf("Kairo's own project: %v", err)
	}
}

func TestAProjectWithNoDataLeftIsRemovedAtOnce(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, mergeManifest("empty", [2]string{"idle", "data"}))); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CancelTask(ctx, "empty", "idle", "tester", false); err != nil {
		t.Fatal(err)
	}
	got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "empty", Actor: "tester"})
	if err != nil || !got.Removed || got.Tasks != 1 || got.Waiting != 0 {
		t.Fatalf("removal %+v %v", got, err)
	}
	if _, err := store.GetProjectStatus(ctx, "empty"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("the removed project: %v", err)
	}
}

func TestAProjectWhoseWaitingExecutionAForcedPauseWithdrewIsRemoved(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	forceProject(t, store, false)
	ctx := context.Background()
	scope := taskScopeID(t, store, "orchestrated", "work", "job")
	op, err := store.ForcePauseScope(ctx, scope, "tester", "force-1", ForceStopSpec{GraceSeconds: 30})
	if err != nil {
		t.Fatal(err)
	}
	reconcilePauses(t, store)
	if stops, err := store.ListForceStops(ctx, op.ID); err != nil || len(stops) != 1 || stops[0].State != "withdrawn" {
		t.Fatalf("force stops %+v %v", stops, err)
	}
	for _, task := range []string{"job", "after"} {
		if _, err := store.CancelTask(ctx, "orchestrated", task, "tester", false); err != nil {
			t.Fatal(err)
		}
	}
	got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "orchestrated", Actor: "tester"})
	if err != nil || !got.Removed || got.Executions != 1 {
		t.Fatalf("removal %+v %v", got, err)
	}
	var stops int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM force_stops`).Scan(&stops); err != nil || stops != 0 {
		t.Fatalf("force stops left %d %v", stops, err)
	}
}

func TestAProjectThatRanIsNotRemoved(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, err := store.ApplyProject(ctx, projectSpec(t, mergeManifest("ran", [2]string{"once", "data"}))); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	completeNextOrchestrationExecution(t, store, 0)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "ran"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "executions that ran") {
		t.Fatalf("a project that ran: %v", err)
	}
	if _, err := store.GetProjectStatus(ctx, "ran"); err != nil {
		t.Fatal(err)
	}
}

func TestAProjectWhoseImportIsNotCopiedYetIsNotRemovedNorImportedIntoWhileRemoved(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CancelTask(ctx, "imp", "noop", "tester", false); err != nil {
		t.Fatal(err)
	}
	imported, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{"D:/data/x"}, Name: "x", DeleteSource: true})
	if err != nil || len(imported) != 1 {
		t.Fatalf("import %+v %v", imported, err)
	}
	id, sha := imported[0].ObjectID, strings.Repeat("ab", 32)
	if err := store.RecordPack(ctx, data.PackMade{ObjectID: id, ExecutorID: "win-exec", PackPath: "D:/kairo/packs/" + id + ".tar.zst", ManifestPath: "D:/kairo/packs/" + id + ".tar.zst.files.tsv",
		PackBytes: 100, ContentBytes: 900, Files: 3, PackSHA256: sha, ManifestSHA256: sha}); err != nil {
		t.Fatal(err)
	}
	refused := func(when string) {
		t.Helper()
		if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), id+" has its pack on its node") {
			t.Fatalf("removed with its data's pack on the node %s: %v", when, err)
		}
	}
	refused("not copied yet")
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at) VALUES($1,'e-durable','win-exec','E:/kairo','202612','verified',$2,$2,$2)`, id, now()); err != nil {
		t.Fatal(err)
	}
	refused("copied, not deleted yet")
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted' WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"})
	if err != nil || got.Removed || got.Dropped != 1 || got.Waiting != 1 {
		t.Fatalf("removal %+v %v", got, err)
	}
	if _, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{"D:/data/late"}, Name: "late"}); !errors.Is(err, ErrProjectRemoving) {
		t.Fatalf("an import into a project being removed: %v", err)
	}
	if _, err := store.testExec(`DELETE FROM object_copies WHERE object_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if removed, err := store.FinishProjectRemovals(ctx); err != nil || !slices.Equal(removed, []string{"imp"}) {
		t.Fatalf("removed once its copies are deleted: %v %v", removed, err)
	}
}

func TestAProjectWhosePackIsOnAStoreNoLongerDeclaredIsRemoved(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CancelTask(ctx, "imp", "noop", "tester", false); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,pack_path,project_scope_id,state,name,created_at,updated_at)
		SELECT 'obj_old','import','obj_old','gone-scratch','win-exec','F:/kairo','F:/data/old','F:/kairo/packs/obj_old.tar.zst',id,'packed','old',$1,$1 FROM coordination_scopes WHERE kind='project' AND external_key='imp'`, now()); err != nil {
		t.Fatal(err)
	}
	if got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); err != nil || !got.Removed {
		t.Fatalf("removal %+v %v", got, err)
	}
}

func TestAProjectWhoseDefaultImportWasCopiedIsRemoved(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CancelTask(ctx, "imp", "noop", "tester", false); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,pack_path,project_scope_id,state,source_state,name,created_at,updated_at)
		SELECT 'obj_own','import','obj_own','d-scratch','win-exec','D:/kairo','D:/data/own','D:/kairo/packs/obj_own.tar.zst',id,'packed','kept','own',$1,$1 FROM coordination_scopes WHERE kind='project' AND external_key='imp'`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at) VALUES('obj_own','e-durable','win-exec','E:/kairo','202612','verified',$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,source_state,created_at,updated_at)
		SELECT 'obj_snap','run-snapshot','exe_gone~1','d-scratch','win-exec','D:/kairo','D:/kairo/outputs/exe_gone',id,'packed','kept',$1,$1 FROM coordination_scopes WHERE kind='project' AND external_key='imp'`, now()); err != nil {
		t.Fatal(err)
	}
	got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"})
	if err != nil || got.Removed || got.Dropped != 1 || got.Waiting != 1 {
		t.Fatalf("removal of a project whose import, made without --delete-source, is left where it is: %+v %v", got, err)
	}
	if _, err := store.testExec(`DELETE FROM object_copies WHERE object_id='obj_own'`); err != nil {
		t.Fatal(err)
	}
	if removed, err := store.FinishProjectRemovals(ctx); err != nil || !slices.Equal(removed, []string{"imp"}) {
		t.Fatalf("removed once its copies are deleted: %v %v", removed, err)
	}
}

func TestAProjectIsNotRemovedWhileAPackOfItsDataIsOnANode(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CancelTask(ctx, "imp", "noop", "tester", false); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"obj_dropped", "obj_moving"} {
		if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,pack_path,project_scope_id,state,name,delete_source,created_at,updated_at)
			SELECT $1,'import',$1,'d-scratch','win-exec','D:/kairo','D:/data/'||$1,'D:/kairo/packs/'||$1||'.tar.zst',id,'packed',$1,TRUE,$2,$2 FROM coordination_scopes WHERE kind='project' AND external_key='imp'`, id, now()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`UPDATE data_objects SET lifecycle='temporal',dropped_at=$1 WHERE id='obj_dropped'`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted',transfer_state='packing',pack_path=NULL WHERE id='obj_moving'`); err != nil {
		t.Fatal(err)
	}
	refused := func(when, why string) {
		t.Helper()
		if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), why) {
			t.Fatalf("removed %s: %v", when, err)
		}
	}
	refused("with a dropped object's pack on its node", "obj_dropped has its pack on its node still")
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted' WHERE id='obj_dropped'`); err != nil {
		t.Fatal(err)
	}
	refused("while a pack to bring its data to a node is made", "obj_moving has a pack to bring it to a node")
	if _, err := store.testExec(`UPDATE data_objects SET transfer_state=NULL WHERE id='obj_moving'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at) VALUES('obj_moving','e-durable','win-exec','E:/kairo','202612','verified',$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); err != nil || got.Removed || got.Waiting != 1 {
		t.Fatalf("removal %+v %v", got, err)
	}
	if _, err := store.testExec(`DELETE FROM object_copies WHERE object_id='obj_moving'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET transfer_state='packed',pack_path='D:/kairo/transfers/obj_moving.tar.zst' WHERE id='obj_moving'`); err != nil {
		t.Fatal(err)
	}
	if removed, err := store.FinishProjectRemovals(ctx); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "obj_moving has a pack to bring it to a node") || len(removed) != 0 {
		t.Fatalf("finished with a pack to bring its data to a node on the node: %v %v", removed, err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET transfer_state=NULL,pack_path=NULL WHERE id='obj_moving'`); err != nil {
		t.Fatal(err)
	}
	if removed, err := store.FinishProjectRemovals(ctx); err != nil || !slices.Equal(removed, []string{"imp"}) {
		t.Fatalf("removed once its packs are gone: %v %v", removed, err)
	}
}

func TestAProjectIsNotRemovedWhileASourceOfItsDataIsBeingDeletedNorFetchedFromWhileRemoved(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CancelTask(ctx, "imp", "noop", "tester", false); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := store.db.QueryRow(`SELECT id FROM coordination_scopes WHERE kind='project' AND external_key='imp'`).Scan(&project); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"obj_regen", "obj_kept"} {
		if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,source_state,name,lifecycle,created_at,updated_at)
			VALUES($1,'import',$1,'d-scratch','win-exec','D:/kairo','D:/data/'||$1,$2,'packed','evicting',$1,'temporal',$3,$3)`, id, project, now()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted',lifecycle='durable' WHERE id='obj_kept'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at) VALUES('obj_kept','e-durable','win-exec','E:/kairo','202612','verified',$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "obj_regen has its source directory being deleted") {
		t.Fatalf("removed while an eviction deletes its data's directory: %v", err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='evicted' WHERE id='obj_regen'`); err != nil {
		t.Fatal(err)
	}
	if got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); err != nil || got.Removed || got.Waiting != 1 {
		t.Fatalf("removal %+v %v", got, err)
	}
	if _, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node", Objects: []string{"obj_regen"}}); !errors.Is(err, ErrProjectRemoving) {
		t.Fatalf("a fetch of data of a project being removed: %v", err)
	}
	if _, err := store.testExec(`DELETE FROM object_copies WHERE object_id='obj_kept'`); err != nil {
		t.Fatal(err)
	}
	if got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); err != nil || !got.Removed {
		t.Fatalf("removal once its copies are deleted %+v %v", got, err)
	}
	if done, err := store.finishProjectRemoval(ctx, project, "imp", "tester"); err != nil || done {
		t.Fatalf("a removal finished again: %v %v", done, err)
	}
	var events int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM coordination_events WHERE event_type='project_removed' AND aggregate_id=$1`, project).Scan(&events); err != nil || events != 1 {
		t.Fatalf("%d project_removed events: %v", events, err)
	}
}
