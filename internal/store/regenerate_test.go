package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/selectors"
)

func TestTemporalDataIsMadeAgainWhereItIsRead(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/")
	ctx := context.Background()
	declareTestStore(t, store,
		machine.Store{ID: "w-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "/var/kairo", Filesystem: "/"},
	)
	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "sumire"
[[tasks]]
name = "build"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["build-dataset"]
cwd = "/work"
regenerable = true
[tasks.execution.executor]
labels = { environment = "wsl2" }
`)); err != nil {
		t.Fatal(err)
	}
	listOf := func(mtime, sha string) string {
		return "path\tbytes\tsha256\tmtime_ns\nshard-0.bin\t4\t" + sha + "\t" + mtime + "\n"
	}
	same := strings.Repeat("ab", 32)
	run := func(list string) (string, string, *Launch) {
		t.Helper()
		if err := store.ReconcileProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
		build := authorizeNext(t, store)
		path := "/var/kairo/outputs/" + build.RunID
		if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: build.Attempt.ID, LeaseID: build.Lease.ID, Epoch: build.Lease.CoordinationEpoch, RunID: build.RunID,
			StoreID: "w-scratch", ExecutorID: "executor", Root: "/var/kairo", Path: path}); err != nil {
			t.Fatal(err)
		}
		epoch := build.Lease.CoordinationEpoch
		if err := store.ActivateLaunch(ctx, build.Attempt.ID, build.Lease.ID, epoch, build.AuthorizationToken, 100, "launcher:100"); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordTerminal(ctx, build.Attempt.ID, build.Lease.ID, epoch, 0, ""); err != nil {
			t.Fatal(err)
		}
		refreshSchedulerGPU(t, store)
		if err := store.FinalizeQuiescence(ctx, build.Attempt.ID, build.Lease.ID, epoch); err != nil {
			t.Fatal(err)
		}
		if err := store.ReconcileProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
		orders, err := store.PacksToMake(ctx, "executor")
		if err != nil || len(orders) != 1 || !orders[0].Identity || orders[0].SourceID != build.RunID {
			t.Fatalf("orders %+v %v", orders, err)
		}
		sum := sha256.Sum256([]byte(list))
		if err := store.RecordPack(ctx, data.PackMade{ObjectID: orders[0].ObjectID, ExecutorID: "executor", ManifestPath: "/var/kairo/packs/" + orders[0].ObjectID + ".tar.zst.files.tsv",
			ContentBytes: 4, Files: 1, ManifestSHA256: hex.EncodeToString(sum[:]), Identity: true, Manifest: list}); err != nil {
			t.Fatal(err)
		}
		return build.RunID, orders[0].ObjectID, build
	}
	evict := func(objectID, runID string) {
		t.Helper()
		if _, err := store.testExec(`UPDATE data_objects SET source_state='evicted' WHERE id=$1`, objectID); err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`UPDATE run_outputs SET state='deleted' WHERE run_id=$1`, runID); err != nil {
			t.Fatal(err)
		}
	}
	firstRun, first, _ := run(listOf("1", same))
	if _, err := store.testExec(`UPDATE data_objects SET name='v8' WHERE id=$1`, first); err != nil {
		t.Fatal(err)
	}
	evict(first, firstRun)
	declared, err := data.DeclaredStores(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	submitReader := func(id string, in datainput.Input) ExecutionRequest {
		t.Helper()
		reader := schedulerExecutionSpec(id)
		reader.Scope.Project = "sumire"
		reader.Exclusive, reader.Checkpointable, reader.Preemptible = []ExclusiveRequest{}, false, false
		reader.Inputs = []datainput.Input{in}
		execution, _, err := store.SubmitExecution(ctx, reader)
		if err != nil {
			t.Fatal(err)
		}
		return execution
	}
	reader := submitReader("reader", datainput.Input{Name: "data", Object: first})
	if node := selectors.Node(string(reader.ExecutorSelector)); node != "node" {
		t.Fatalf("reader planned onto %q", node)
	}
	inputs := func(in datainput.Input) string {
		body, _ := json.Marshal([]datainput.Input{in})
		return string(body)
	}
	wait := func(in datainput.Input) string {
		t.Helper()
		why, err := data.InputsWaitTx(ctx, store.db, declared, reader.ProjectScopeID, string(reader.ExecutorSelector), inputs(in))
		if err != nil {
			t.Fatal(err)
		}
		return why
	}
	byID := datainput.Input{Name: "data", Object: first}
	if why := wait(byID); !strings.Contains(why, "to be made again on node by task build") {
		t.Fatalf("wait: %q", why)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var ordinal int
	if err := store.db.QueryRowContext(ctx, `SELECT regeneration_ordinal FROM data_objects WHERE id=$1`, first).Scan(&ordinal); err != nil || ordinal != 1 {
		t.Fatalf("ordered %d %v", ordinal, err)
	}
	if why := wait(byID); !strings.Contains(why, "being made again on node by task build") {
		t.Fatalf("wait: %q", why)
	}
	byTask := datainput.Input{Name: "data", Task: "build"}
	if why := wait(byTask); !strings.Contains(why, "being made again on node by task build") {
		t.Fatalf("a reader of task build while it is made again: %q", why)
	}
	if why, err := data.InputsUnendedTx(ctx, store.db, reader.ProjectScopeID, sql.NullString{String: inputs(byTask), Valid: true}); err != nil || why != "" {
		t.Fatalf("a rerun only to make data again holds back the task's readers: %q %v", why, err)
	}
	var selector string
	if err := store.db.QueryRowContext(ctx, `SELECT e.executor_selector_json FROM execution_requests e JOIN orchestration_task_executions o ON o.execution_id=e.id WHERE o.execution_ordinal=1`).Scan(&selector); err != nil || selectors.Node(selector) != "node" {
		t.Fatalf("rerun %s %v", selector, err)
	}
	secondRun, second, _ := run(listOf("2", same))
	for _, in := range []datainput.Input{byID, {Name: "data", Data: "v8"}} {
		if why := wait(in); why != "" {
			t.Fatalf("%+v made again, still waiting: %q", in, why)
		}
		src, err := data.InputSourceTx(ctx, store.db, declared, reader.ProjectScopeID, in)
		if err != nil || len(src.Places) != 1 || src.Places[0].Path != "/var/kairo/outputs/"+secondRun || src.Places[0].Object != second {
			t.Fatalf("%+v read at %+v %v", in, src.Places, err)
		}
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='present' WHERE id=$1`, first); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE run_outputs SET state='active' WHERE run_id=$1`, firstRun); err != nil {
		t.Fatal(err)
	}
	src, err := data.InputSourceTx(ctx, store.db, declared, reader.ProjectScopeID, byTask)
	if err != nil || len(src.Places) != 2 || src.Places[0].Object != second || src.Places[1].Object != first || src.Places[1].Path != "/var/kairo/outputs/"+firstRun {
		t.Fatalf("the copy it was made again from is not read: %+v %v", src.Places, err)
	}
	evict(first, firstRun)
	if why, err := data.PinnedSourceTx(ctx, store.db, second); err != nil || !strings.Contains(why, "reads it") {
		t.Fatalf("what stands for an object read is not pinned: %q %v", why, err)
	}
	evict(second, secondRun)
	if why := wait(byID); !strings.Contains(why, "to be made again") {
		t.Fatalf("wait: %q", why)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	run(listOf("3", strings.Repeat("ef", 32)))
	why := wait(byID)
	if !strings.HasPrefix(why, "input data: made again by run") || !strings.Contains(why, "0 files missing, 0 added, 1 changed (shard-0.bin)") {
		t.Fatalf("wait: %q", why)
	}
	for i := 0; i < 2; i++ {
		if err := store.ReconcileProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var state string
	if err := store.db.QueryRowContext(ctx, `SELECT state FROM orchestration_tasks WHERE name='build'`).Scan(&state); err != nil || state != "succeeded" {
		t.Fatalf("rerun again for a difference: %s %v", state, err)
	}
}

func TestFileListsCompareWithoutMtimes(t *testing.T) {
	head := "path\tbytes\tsha256\tmtime_ns\n"
	a := head + "a\t1\tx\t1\nb\t2\ty\t1\n"
	for list, want := range map[string]string{
		head + "b\t2\ty\t9\na\t1\tx\t9\n":             "",
		head + "a\t1\tx\t1\n":                         "1 files missing, 0 added, 0 changed (b)",
		head + "a\t1\tz\t1\nb\t2\ty\t1\nc\t0\tw\t1\n": "0 files missing, 1 added, 1 changed (a)",
	} {
		if got := data.CompareFileLists(a, list); got != want {
			t.Fatalf("%q: %q, want %q", list, got, want)
		}
	}
}

func temporalDataEvicted(t *testing.T) (*Store, string) {
	t.Helper()
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/")
	ctx := context.Background()
	declareTestStore(t, store,
		machine.Store{ID: "w-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "/var/kairo", Filesystem: "/"},
	)
	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "sumire"
[[tasks]]
name = "build"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["build-dataset"]
cwd = "/work"
regenerable = true
[tasks.execution.executor]
labels = { environment = "wsl2" }
`)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	build := authorizeNext(t, store)
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: build.Attempt.ID, LeaseID: build.Lease.ID, Epoch: build.Lease.CoordinationEpoch, RunID: build.RunID,
		StoreID: "w-scratch", ExecutorID: "executor", Root: "/var/kairo", Path: "/var/kairo/outputs/" + build.RunID}); err != nil {
		t.Fatal(err)
	}
	epoch := build.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, build.Attempt.ID, build.Lease.ID, epoch, build.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordTerminal(ctx, build.Attempt.ID, build.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err := store.FinalizeQuiescence(ctx, build.Attempt.ID, build.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	orders, err := store.PacksToMake(ctx, "executor")
	if err != nil || len(orders) != 1 || !orders[0].Identity {
		t.Fatalf("orders %+v %v", orders, err)
	}
	list := "path\tbytes\tsha256\tmtime_ns\nshard-0.bin\t4\t" + strings.Repeat("ab", 32) + "\t1\n"
	sum := sha256.Sum256([]byte(list))
	object := orders[0].ObjectID
	if err = store.RecordPack(ctx, data.PackMade{ObjectID: object, ExecutorID: "executor", ManifestPath: "/var/kairo/packs/" + object + ".tar.zst.files.tsv",
		ContentBytes: 4, Files: 1, ManifestSHA256: hex.EncodeToString(sum[:]), Identity: true, Manifest: list}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.testExec(`UPDATE data_objects SET source_state='evicted' WHERE id=$1`, object); err != nil {
		t.Fatal(err)
	}
	if _, err = store.testExec(`UPDATE run_outputs SET state='deleted' WHERE run_id=$1`, build.RunID); err != nil {
		t.Fatal(err)
	}
	return store, object
}

func temporalDataReader(t *testing.T, store *Store, object string) ExecutionRequest {
	t.Helper()
	reader := schedulerExecutionSpec("reader")
	reader.Scope.Project = "sumire"
	reader.Exclusive, reader.Checkpointable, reader.Preemptible = []ExclusiveRequest{}, false, false
	reader.Inputs = []datainput.Input{{Name: "data", Object: object}}
	execution, _, err := store.SubmitExecution(context.Background(), reader)
	if err != nil {
		t.Fatal(err)
	}
	return execution
}

func temporalDataOrderedAgain(t *testing.T, store *Store, object string) bool {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := store.ReconcileProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var ordered *int64
	if err := store.db.QueryRowContext(ctx, `SELECT regeneration_ordinal FROM data_objects WHERE id=$1`, object).Scan(&ordered); err != nil {
		t.Fatal(err)
	}
	return ordered != nil
}

func TestTemporalDataIsNotOrderedMadeAgainForWorkBehindAClosedGateUntilItOpens(t *testing.T) {
	store, object := temporalDataEvicted(t)
	ctx := context.Background()
	execution := temporalDataReader(t, store, object)
	if _, err := store.PauseScope(ctx, execution.ProjectScopeID, "test", "pause-sumire"); err != nil {
		t.Fatal(err)
	}
	if temporalDataOrderedAgain(t, store, object) {
		t.Fatal("ordered made again for work behind a closed gate")
	}
	if _, err := store.ResumeScope(ctx, execution.ProjectScopeID, "test"); err != nil {
		t.Fatal(err)
	}
	if !temporalDataOrderedAgain(t, store, object) {
		t.Fatal("not ordered made again once the gate opened")
	}
}

func TestTemporalDataIsNotOrderedMadeAgainWhereItsTaskCannotRun(t *testing.T) {
	store, object := temporalDataEvicted(t)
	ctx := context.Background()
	if _, err := store.testExec(`UPDATE executors SET attributes_json='{}' WHERE id='executor'`); err != nil {
		t.Fatal(err)
	}
	declared, err := data.DeclaredStores(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	execution := temporalDataReader(t, store, object)
	body, _ := json.Marshal([]datainput.Input{{Name: "data", Object: object}})
	why, err := data.InputsWaitTx(ctx, store.db, declared, execution.ProjectScopeID, string(execution.ExecutorSelector), string(body))
	if err != nil || !strings.Contains(why, "cannot make again on node") {
		t.Fatalf("wait: %q %v", why, err)
	}
	if temporalDataOrderedAgain(t, store, object) {
		t.Fatal("ordered made again where its task cannot run")
	}
}
