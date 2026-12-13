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
	ended, current, unused, live, recent := testSnapshot(t, store, "a"), testSnapshot(t, store, "b"), testSnapshot(t, store, "c"), testSnapshot(t, store, "d"), testSnapshot(t, store, "e")
	if _, err := store.ApplyProject(ctx, spec(ended, "train")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, spec(current, "train", "eval")); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-SourceRetention - 24*time.Hour).UTC().Format(time.RFC3339Nano)
	for _, statement := range []string{
		`UPDATE orchestration_tasks SET state='succeeded' WHERE name='train'`,
		`UPDATE orchestration_tasks SET source_snapshot_id='` + live + `' WHERE name='eval'`,
		`UPDATE source_snapshots SET created_at='` + old + `' WHERE id IN('` + strings.Join([]string{ended, current, unused, live}, "','") + `')`,
	} {
		if _, err := store.testExec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	var removed []string
	pruned, _, err := store.PruneSourceSnapshots(ctx, time.Now().Add(-SourceRetention), func(id string) error {
		removed = append(removed, id)
		return nil
	})
	slices.Sort(pruned)
	slices.Sort(removed)
	want := []string{ended, unused}
	slices.Sort(want)
	if err != nil || !slices.Equal(pruned, want) || !slices.Equal(removed, want) {
		t.Fatalf("removed %v (files of %v) %v; want %v: of a finished task's and an unused one, not the project's current %s, a pending task's %s nor the recent %s", pruned, removed, err, want, current, live, recent)
	}
	for _, id := range want {
		if known, err := sourceKnownTx(ctx, store.db, id); err != nil || known {
			t.Fatalf("a removed snapshot %s still known to an apply: %v %v", id, known, err)
		}
	}
	if again, _, err := store.PruneSourceSnapshots(ctx, time.Now().Add(-SourceRetention), func(string) error { return nil }); err != nil || len(again) != 0 {
		t.Fatalf("removed again: %v %v", again, err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET state='pending' WHERE name='train'`); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var state, result string
	if err := store.db.QueryRowContext(ctx, `SELECT state,COALESCE(result_json,'') FROM orchestration_tasks WHERE name='train'`).Scan(&state, &result); err != nil {
		t.Fatal(err)
	}
	if state != "blocked" || !strings.Contains(result, "was removed") {
		t.Fatalf("a task whose code snapshot was removed: %s %s", state, result)
	}
	testSnapshot(t, store, "a")
	if known, err := sourceKnownTx(ctx, store.db, ended); err != nil || !known {
		t.Fatalf("a removed snapshot sent again is not known: %v %v", known, err)
	}
	var restored int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM coordination_events WHERE event_type='source_snapshot_restored' AND aggregate_id=$1`, ended).Scan(&restored); err != nil || restored != 1 {
		t.Fatalf("restored events %d %v", restored, err)
	}
}
