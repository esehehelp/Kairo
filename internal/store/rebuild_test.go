package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"kairo/internal/orchestration"
	"kairo/internal/sourcesnap"
)

func rebuildSnapshot(t *testing.T, store *Store, files map[string]string) string {
	t.Helper()
	list := sourcesnap.ListHeader + "\n"
	for _, name := range []string{"pyproject.toml", "sdk/kairo.py", "src/a.py", "uv.lock"} {
		list += name + "\t1\t" + strings.Repeat(files[name], 64)[:64] + "\t1\n"
	}
	id, err := sourcesnap.ID(list)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(list))
	if err := store.RecordSourceSnapshot(context.Background(), SourceSnapshot{ID: id, PackBytes: 10, PackSHA256: strings.Repeat("ab", 32), ListSHA256: hex.EncodeToString(sum[:]),
		List: list, Files: 4, ContentBytes: 4, Project: "neo", SourceName: "code"}); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestATaskIsRunAgainWhenWhatItsRebuildWhenNamesChanges(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	otherPin := "docker.io/library/python@sha256:" + strings.Repeat("1", 64)
	spec := func(snapshot, envPin, readerPin string) orchestration.Validated {
		t.Helper()
		body := "schema_version = 1\n[project]\nname = \"neo\"\n[sources.code]\npaths = [\"pyproject.toml\", \"uv.lock\", \"sdk\", \"src\"]\n[images.py]\nref = \"python:3.13\"\n[images.other]\nref = \"python:3.12\"\n" +
			"[[tasks]]\nname = \"env\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\nrebuild_when = [\"uv.lock\", \"sdk/\", \"pyproject.toml\"]\n" +
			"[tasks.execution]\nschema_version = 2\nargv = [\"sh\", \"build_env.sh\"]\nsource = \"code\"\nimage = \"py\"\n[tasks.execution.executor]\nlabels = { environment = \"wsl2\" }\n" +
			"[[tasks]]\nname = \"train\"\nqueue = \"q\"\ndepends_on = [\"env\"]\npolicy = \"RunToCompletion@v1\"\n" +
			"[tasks.execution]\nschema_version = 2\nargv = [\"python\", \"-m\", \"train\"]\nsource = \"code\"\nimage = \"other\"\n[tasks.execution.executor]\nlabels = { environment = \"wsl2\" }\n" +
			"[[tasks.execution.inputs]]\nname = \"env\"\ntask = \"env\"\n"
		v := projectSpec(t, body)
		v.Manifest.Snapshots = map[string]string{"code": snapshot}
		v.Manifest.ImagePins = map[string]string{"py": envPin, "other": readerPin}
		v, err := orchestration.Normalize(v.Manifest)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	files := map[string]string{"pyproject.toml": "a", "sdk/kairo.py": "b", "src/a.py": "c", "uv.lock": "d"}
	snapshot := func(change map[string]string) string {
		t.Helper()
		next := map[string]string{}
		for k, v := range files {
			next[k] = v
		}
		for k, v := range change {
			next[k] = v
		}
		files = next
		return rebuildSnapshot(t, store, files)
	}
	first := snapshot(nil)
	applied, err := store.ApplyProject(ctx, spec(first, testImagePin, otherPin))
	if err != nil {
		t.Fatal(err)
	}
	if len(applied.Warnings) != 1 || !strings.Contains(applied.Warnings[0], "task train reads input env from task env, which is built in image "+testImagePin+", but runs in image "+otherPin) {
		t.Fatalf("warnings %q", applied.Warnings)
	}
	ended := func() {
		t.Helper()
		if _, err := store.testExec(`UPDATE orchestration_tasks SET state='succeeded' WHERE name='env'`); err != nil {
			t.Fatal(err)
		}
	}
	state := func() (string, string, string) {
		t.Helper()
		var st, snap, image string
		if err := store.db.QueryRowContext(ctx, `SELECT state,source_snapshot_id,image_ref FROM orchestration_tasks WHERE name='env'`).Scan(&st, &snap, &image); err != nil {
			t.Fatal(err)
		}
		return st, snap, image
	}
	ended()
	if applied, err = store.ApplyProject(ctx, spec(snapshot(map[string]string{"src/a.py": "e"}), testImagePin, testImagePin)); err != nil || len(applied.Rebuilt) != 0 || len(applied.Warnings) != 0 {
		t.Fatalf("a file rebuild_when does not name changed: %+v %v", applied, err)
	}
	if st, snap, _ := state(); st != "succeeded" || snap != first {
		t.Fatalf("env %s on %s", st, snap)
	}
	second := snapshot(map[string]string{"uv.lock": "f"})
	if applied, err = store.ApplyProject(ctx, spec(second, testImagePin, testImagePin)); err != nil || len(applied.Rebuilt) != 1 || !strings.HasPrefix(applied.Rebuilt[0], "env: files it names in source snapshot "+second) {
		t.Fatalf("uv.lock changed: %+v %v", applied, err)
	}
	if st, snap, image := state(); st != "pending" || snap != second || image != testImagePin {
		t.Fatalf("env %s on %s in %s", st, snap, image)
	}
	var rerunOn string
	if err := store.db.QueryRowContext(ctx, `SELECT r.source_snapshot_id FROM orchestration_task_reruns r JOIN orchestration_tasks t ON t.task_scope_id=r.task_scope_id WHERE t.name='env' ORDER BY r.execution_ordinal DESC LIMIT 1`).Scan(&rerunOn); err != nil || rerunOn != second {
		t.Fatalf("run again on %q %v", rerunOn, err)
	}
	if applied, err = store.ApplyProject(ctx, spec(snapshot(map[string]string{"sdk/kairo.py": "g"}), testImagePin, testImagePin)); err != nil || len(applied.Rebuilt) != 0 || len(applied.Warnings) != 1 || !strings.Contains(applied.Warnings[0], "it is pending; apply again once it has ended") {
		t.Fatalf("changed while it is pending: %+v %v", applied, err)
	}
	ended()
	third := files
	if applied, err = store.ApplyProject(ctx, spec(rebuildSnapshot(t, store, third), testImagePin, testImagePin)); err != nil || len(applied.Rebuilt) != 1 {
		t.Fatalf("the change kept for after it ended: %+v %v", applied, err)
	}
	ended()
	if applied, err = store.ApplyProject(ctx, spec(rebuildSnapshot(t, store, third), otherPin, otherPin)); err != nil || len(applied.Rebuilt) != 1 || applied.Rebuilt[0] != "env: its image (docker.io/library/python@sha256:5e2bdb1b0d54 to docker.io/library/python@sha256:111111111111)" {
		t.Fatalf("image changed: %+v %v", applied, err)
	}
	if _, _, image := state(); image != otherPin {
		t.Fatalf("env runs again in %s", image)
	}
	ended()
	if applied, err = store.ApplyProject(ctx, spec(rebuildSnapshot(t, store, third), otherPin, otherPin)); err != nil || len(applied.Rebuilt) != 0 {
		t.Fatalf("nothing changed: %+v %v", applied, err)
	}
	bad := projectSpec(t, "schema_version = 1\n[project]\nname = \"neo\"\n[sources.code]\npaths = [\"pyproject.toml\", \"uv.lock\", \"sdk\", \"src\"]\n[[tasks]]\nname = \"x\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\nrebuild_when = [\"missing.lock\"]\n[tasks.execution]\nschema_version = 2\nargv = [\"true\"]\nsource = \"code\"\n[tasks.execution.executor]\nlabels = { environment = \"wsl2\" }\n")
	bad.Manifest.Snapshots = map[string]string{"code": first}
	if bad, err = orchestration.Normalize(bad.Manifest); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, bad); err == nil || !strings.Contains(err.Error(), `rebuild_when "missing.lock" is no file or directory of its source`) {
		t.Fatalf("a path in no file: %v", err)
	}
}
