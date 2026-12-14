package store

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"kairo/internal/orchestration"
)

func TestCodeSnapshotsOldAndUsedByNoLiveTaskAreRemoved(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	spec := func(snapshot string, tasks ...string) orchestration.Validated {
		t.Helper()
		body := "schema_version = 1\n[project]\nname = \"sumire\"\n[sources.code]\npaths = [\"src\"]\n"
		for _, name := range tasks {
			body += "[[tasks]]\nname = \"" + name + "\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"python\", \"-m\", \"train\"]\nsource = \"code\"\n[tasks.execution.executor]\nlabels = { environment = \"wsl2\" }\n"
		}
		v := projectSpec(t, body)
		v.Manifest.Snapshots = map[string]string{"code": snapshot}
		v, err := orchestration.Normalize(v.Manifest)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	made, ended, current, unused, live, staged, recent := testSnapshot(t, store, "m"), testSnapshot(t, store, "a"), testSnapshot(t, store, "b"),
		testSnapshot(t, store, "c"), testSnapshot(t, store, "d"), testSnapshot(t, store, "s"), testSnapshot(t, store, "e")
	for _, a := range []struct {
		snapshot, task string
	}{{made, "prep"}, {ended, "train"}, {current, "eval"}} {
		if _, err := store.ApplyProject(ctx, spec(a.snapshot, a.task)); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	insertPacked(t, store, "obj_made", "executor", "d-scratch", "D:/kairo", strings.Repeat("ab", 32))
	old := time.Now().Add(-SourceRetention - 24*time.Hour).UTC().Format(time.RFC3339Nano)
	for _, statement := range []string{
		`UPDATE execution_requests SET state='terminal' WHERE task_scope_id IN(SELECT task_scope_id FROM orchestration_tasks WHERE name IN('prep','train'))`,
		`UPDATE orchestration_tasks SET state='succeeded' WHERE name IN('prep','train')`,
		`UPDATE orchestration_tasks SET source_snapshot_id='` + live + `' WHERE name='eval'`,
		`UPDATE execution_requests SET stream_snapshot_id='` + staged + `' WHERE task_scope_id=(SELECT task_scope_id FROM orchestration_tasks WHERE name='eval')`,
		`UPDATE data_objects SET lifecycle='temporal',producer_task_scope_id=(SELECT task_scope_id FROM orchestration_tasks WHERE name='prep') WHERE id='obj_made'`,
		`UPDATE source_snapshots SET created_at='` + old + `' WHERE id<>'` + recent + `'`,
	} {
		if _, err := store.testExec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	original, err := store.SourceSnapshotByID(ctx, ended)
	if err != nil {
		t.Fatal(err)
	}
	pruned, _, err := store.PruneSourceSnapshots(ctx, time.Now().Add(-SourceRetention))
	slices.Sort(pruned)
	want := []string{ended, unused}
	slices.Sort(want)
	if err != nil || !slices.Equal(pruned, want) {
		t.Fatalf("removed %v %v; want %v: a finished task's and an unused one, not the project's current %s, a pending task's %s, a waiting run's stages %s, a regenerable output's producer's %s nor the recent %s",
			pruned, err, want, current, live, staged, made, recent)
	}
	gone, err := store.PrunedSources(ctx, []string{ended, unused, current, "src_unknown"})
	if err != nil || len(gone) != 2 || !gone[ended] || !gone[unused] {
		t.Fatalf("pruned sources %v %v", gone, err)
	}
	if known, err := sourceKnownTx(ctx, store.db, ended); err != nil || known {
		t.Fatalf("a removed snapshot still known to an apply: %v %v", known, err)
	}
	var list, listSHA string
	if err := store.db.QueryRowContext(ctx, `SELECT list,list_sha256 FROM source_snapshots WHERE id=$1`, ended).Scan(&list, &listSHA); err != nil || list != "" || listSHA != original.ListSHA256 {
		t.Fatalf("a removed snapshot keeps its list (%d bytes) or lost its checksum (%q) %v", len(list), listSHA, err)
	}
	if _, err := store.ApplyProject(ctx, spec(ended, "late")); err == nil || !strings.Contains(err.Error(), "removed for age") {
		t.Fatalf("an apply naming a removed snapshot: %v", err)
	}
	if again, _, err := store.PruneSourceSnapshots(ctx, time.Now().Add(-SourceRetention)); err != nil || len(again) != 0 {
		t.Fatalf("removed again: %v %v", again, err)
	}
	if _, err := store.ApplyProject(ctx, spec(current, "late")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET source_snapshot_id='` + ended + `' WHERE name='late'`); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var state, result string
	if err := store.db.QueryRowContext(ctx, `SELECT state,COALESCE(result_json,'') FROM orchestration_tasks WHERE name='late'`).Scan(&state, &result); err != nil {
		t.Fatal(err)
	}
	if state != "blocked" || !strings.Contains(result, "was removed") {
		t.Fatalf("a task whose code snapshot was removed: %s %s", state, result)
	}
	snap := original
	snap.PackBytes, snap.PackSHA256 = 77, strings.Repeat("cd", 32)
	if err := store.RecordSourceSnapshot(ctx, snap); err != nil {
		t.Fatal(err)
	}
	restored, err := store.SourceSnapshotByID(ctx, ended)
	if err != nil || restored.PrunedAt != "" || restored.PackBytes != 77 || restored.PackSHA256 != snap.PackSHA256 || restored.CreatedAt != original.CreatedAt || restored.List != original.List {
		t.Fatalf("sent again: pruned at %q, %d bytes, sha %s, made %s (was %s) %v", restored.PrunedAt, restored.PackBytes, restored.PackSHA256, restored.CreatedAt, original.CreatedAt, err)
	}
	var sent string
	if err := store.db.QueryRowContext(ctx, `SELECT COALESCE(sent_at,'') FROM source_snapshots WHERE id=$1`, ended).Scan(&sent); err != nil || sent <= old {
		t.Fatalf("a snapshot sent again is not counted as sent now for its retention: %q %v", sent, err)
	}
	var events int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM coordination_events WHERE event_type='source_snapshot_restored' AND aggregate_id=$1`, ended).Scan(&events); err != nil || events != 1 {
		t.Fatalf("restored events %d %v", events, err)
	}
}
