package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/store/data"
	"kairo/internal/store/selectors"
)

func continuationPinnedForInputs(t *testing.T) (*Store, string, string, string) {
	t.Helper()
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{"environment":"wsl2","maker":"yes","pack_addr":"192.0.2.1:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertNode(ctx, Node{ID: "node2", Name: "node2", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "exec2", NodeID: "node2", Kind: "local", Attributes: json.RawMessage(`{"environment":"wsl2","pack_addr":"192.0.2.2:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "node", "D:")
	addTestDisk(t, store, "node2", "/")
	applyInputsMachines(t, store, false)
	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "chain"
[[tasks]]
name = "make"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "make.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2", maker = "yes" }
[[tasks]]
name = "train"
queue = "q"
depends_on = ["make"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "train.py"]
cwd = "/work"
checkpointable = true
preemptible = true
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
[[tasks.execution.inputs]]
name = "corpus"
task = "make"
`)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	make := reserveOn(t, store, "executor")
	if make == nil {
		t.Fatal("make not placed on node")
	}
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: make.Attempt.ID, LeaseID: make.Lease.ID, Epoch: make.Lease.CoordinationEpoch, RunID: make.RunID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + make.RunID}); err != nil {
		t.Fatal(err)
	}
	hog := schedulerExecutionSpec("hog")
	hog.Scope = ScopePath{Project: "hogs", Queue: "q", Task: "hog"}
	hogExecution, _, err := store.SubmitExecution(ctx, hog)
	if err != nil {
		t.Fatal(err)
	}
	if held := reserveOn(t, store, "executor"); held == nil || held.Execution.ID != hogExecution.ID {
		t.Fatalf("hog not placed on node: %+v", held)
	}
	epoch := make.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, make.Attempt.ID, make.Lease.ID, epoch, make.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordTerminal(ctx, make.Attempt.ID, make.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeQuiescence(ctx, make.Attempt.ID, make.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	orders, err := store.PacksToMake(ctx, "executor")
	if err != nil || len(orders) != 1 || orders[0].SourceID != make.RunID {
		t.Fatalf("pack orders %+v %v", orders, err)
	}
	objectID := orders[0].ObjectID
	sha := strings.Repeat("ab", 32)
	if err := store.RecordPack(ctx, data.PackMade{ObjectID: objectID, ExecutorID: "executor", PackPath: "D:/kairo/packs/" + objectID + ".tar.zst",
		ManifestPath: "D:/kairo/packs/" + objectID + ".tar.zst.files.tsv", PackBytes: 100, ContentBytes: 900, Files: 3, PackSHA256: sha, ManifestSHA256: sha}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,path,manifest_path,created_at,updated_at,verified_at)
		VALUES($1,'e-durable','executor','D:/kairo-durable','202611','verified','D:/kairo-durable/objects/202611/x.tar.zst','D:/kairo-durable/objects/202611/x.tar.zst.files.tsv',$2,$2,$2)`, objectID, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at,ready_at)
		VALUES($1,'b-scratch','exec2','/srv/kairo-store','/srv/kairo-store/inputs/'||$1,'ready',900,$2,$2,$2)`, objectID, now()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.ReconcileProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.UpsertProvider(ctx, "gpu-provider-2", "node2", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node2", ProviderID: "gpu-provider-2", Kind: "gpu", StableIdentity: "GPU-1", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	applyInputsMachines(t, store, true)
	observeGPU(t, store, "gpu-1")

	var first *Launch
	for range 3 {
		if first = reserveOn(t, store, "exec2"); first != nil {
			break
		}
	}
	if first == nil {
		t.Fatal("train not placed on node2, where its input also is and a GPU is free")
	}
	runID := first.RunID
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: first.Lease.CoordinationEpoch, RunID: runID,
		StoreID: "b-scratch", ExecutorID: "exec2", Root: "/srv/kairo-store", Path: "/srv/kairo-store/outputs/" + runID}); err != nil {
		t.Fatal(err)
	}
	epoch = first.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, first.Attempt.ID, first.Lease.ID, epoch, first.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	commandID, err := store.EnqueueSuspend(ctx, first.Attempt.ID, "scope_pause", "test")
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, first.Attempt.ID, first.Lease.ID, epoch, commandID, phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, first.Attempt.ID, first.Lease.ID, epoch, commandID, "checkpointed", json.RawMessage(`{"continuation_ref":"/kairo/output/step_00032365.pt"}`)); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordTerminal(ctx, first.Attempt.ID, first.Lease.ID, epoch, 75, ""); err != nil {
		t.Fatal(err)
	}
	observeGPU(t, store, "gpu-1")
	if err = store.FinalizeQuiescence(ctx, first.Attempt.ID, first.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var continuation, selector string
	var fromInputs bool
	if err := store.db.QueryRow(`SELECT id,executor_selector_json,node_from_inputs FROM execution_requests WHERE state='waiting' AND input_continuation_ref='/kairo/output/step_00032365.pt'`).Scan(&continuation, &selector, &fromInputs); err != nil {
		t.Fatal(err)
	}
	if node := selectors.Node(selector); node != "node2" || !fromInputs {
		t.Fatalf("the continuation planned onto %q (from its inputs: %v), not node2 where its run's checkpoint is", node, fromInputs)
	}
	return store, continuation, selector, runID
}

func TestAContinuationWithInputsIsPlannedWhereItsRunsCheckpointIs(t *testing.T) {
	store, continuation, selector, runID := continuationPinnedForInputs(t)

	stuck, err := selectors.PinNode(json.RawMessage(selector), "node")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE execution_requests SET executor_selector_json=$1 WHERE id=$2`, string(stuck), continuation); err != nil {
		t.Fatal(err)
	}
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched on node2 while planned onto node: %s", got.Execution.ID)
	}
	if reason, detail := waitOf(t, store, continuation); reason != "replanned" || !strings.Contains(detail, "from node onto node2, where its run's output directory (its checkpoint) is") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	if err := store.db.QueryRow(`SELECT executor_selector_json FROM execution_requests WHERE id=$1`, continuation).Scan(&selector); err != nil || selectors.Node(selector) != "node2" {
		t.Fatalf("selector %s %v", selector, err)
	}
	next := reserveOn(t, store, "exec2")
	if next == nil || next.Execution.ID != continuation || next.RunID != runID || next.Store != "b-scratch" {
		t.Fatalf("continuation launch %+v", next)
	}
	var landings int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM output_landings`).Scan(&landings); err != nil || landings != 0 {
		t.Fatalf("its run's output moved: %d landings %v", landings, err)
	}
}

func TestAContinuationWhoseCheckpointIsMovingKeepsWhatIsHeldForItWhenItsNodeIsUnheardForAMoment(t *testing.T) {
	store, continuation, _, runID := continuationPinnedForInputs(t)
	if _, err := store.testExec(`INSERT INTO output_landings(execution_id,run_id,reason,from_run_id,from_store_id,node_id,state,bytes,created_at,updated_at)
		VALUES($1,$2,'move',$2,'b-scratch','node','bringing',1000,$3,$3)`, continuation, runID, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE id='exec2'`, time.Now().UTC().Add(-2*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if got := reserveOn(t, store, "executor"); got != nil {
		t.Fatalf("launched on node while its checkpoint is still being brought: %s", got.Execution.ID)
	}
	if reason, detail := waitOf(t, store, continuation); reason != "output_moving" {
		t.Fatalf("wait %s %s", reason, detail)
	}
}
