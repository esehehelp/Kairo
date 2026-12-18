package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"kairo/internal/store/plan"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func landingFixture(t *testing.T) *Store {
	t.Helper()
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{"environment":"wsl2","pack_addr":"192.0.2.1:7475"}`), Enabled: true}); err != nil {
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
	applyLandingMachines(t, store, false)
	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "moves"
[[tasks]]
name = "train"
queue = "training"
depends_on = []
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
`)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	return store
}

func applyLandingMachines(t *testing.T, store *Store, node2GPU bool) {
	t.Helper()
	spec := storesSpec(
		machine.Store{ID: "a-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "b-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
	)
	node2 := machine.Node{ID: "node2"}
	if node2GPU {
		node2.GPUs = []string{"GPU-1"}
	}
	spec.Nodes = append(spec.Nodes, node2)
	if _, err := store.ApplyMachines(context.Background(), spec, false); err != nil {
		t.Fatal(err)
	}
}

func addNode2GPU(t *testing.T, store *Store) {
	t.Helper()
	ctx := context.Background()
	if err := store.UpsertProvider(ctx, "gpu-provider-2", "node2", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node2", ProviderID: "gpu-provider-2", Kind: "gpu", StableIdentity: "GPU-1", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	applyLandingMachines(t, store, true)
	observeGPU(t, store, "gpu-1")
}

func observeGPU(t *testing.T, store *Store, resourceID string) {
	t.Helper()
	time.Sleep(2 * time.Millisecond)
	total, free := int64(24<<30), int64(23<<30)
	observed := time.Now().UTC()
	if err := store.RecordObservation(context.Background(), Observation{ResourceID: resourceID, ObservedAt: observed.Format(time.RFC3339Nano), ValidUntil: observed.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
}

func sizeOutput(t *testing.T, store *Store, runID string, bytes int64) {
	t.Helper()
	if _, err := store.testExec(`UPDATE run_outputs SET bytes=$1 WHERE run_id=$2 AND state='active'`, bytes, runID); err != nil {
		t.Fatal(err)
	}
}

func reserveOn(t *testing.T, store *Store, executorID string) *Launch {
	t.Helper()
	ctx := context.Background()
	reservation, err := store.ReserveNext(ctx, executorID)
	if err != nil {
		t.Fatal(err)
	}
	if reservation == nil {
		return nil
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	return launch
}

func suspendWith(t *testing.T, store *Store, launch *Launch, ref string) {
	t.Helper()
	ctx := context.Background()
	epoch := launch.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	commandID, err := store.EnqueueSuspend(ctx, launch.Attempt.ID, "scope_pause", "test")
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, commandID, "checkpointed", json.RawMessage(`{"continuation_ref":"`+ref+`"}`)); err != nil {
		t.Fatal(err)
	}
	if err = store.RecordTerminal(ctx, launch.Attempt.ID, launch.Lease.ID, epoch, 75, ""); err != nil {
		t.Fatal(err)
	}
	observeGPU(t, store, "gpu-0")
	if err = store.FinalizeQuiescence(ctx, launch.Attempt.ID, launch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
}

func waitOf(t *testing.T, store *Store, executionID string) (string, string) {
	t.Helper()
	var reason, detail string
	if err := store.db.QueryRow(`SELECT reason_code,detail_json FROM admission_waits WHERE execution_id=$1`, executionID).Scan(&reason, &detail); err != nil {
		t.Fatalf("wait of %s: %v", executionID, err)
	}
	return reason, detail
}

func landingState(t *testing.T, store *Store, executionID string) (state, node, storeID, objectID string) {
	t.Helper()
	var s, o *string
	if err := store.db.QueryRow(`SELECT state,node_id,store_id,object_id FROM output_landings WHERE execution_id=$1`, executionID).Scan(&state, &node, &s, &o); err != nil {
		t.Fatalf("landing of %s: %v", executionID, err)
	}
	if s != nil {
		storeID = *s
	}
	if o != nil {
		objectID = *o
	}
	return state, node, storeID, objectID
}

func runOutputRow(t *testing.T, store *Store, runID, storeID string) (state string, attempt *string) {
	t.Helper()
	if err := store.db.QueryRow(`SELECT state,last_attempt_id FROM run_outputs WHERE run_id=$1 AND store_id=$2`, runID, storeID).Scan(&state, &attempt); err != nil {
		t.Fatalf("run output %s on %s: %v", runID, storeID, err)
	}
	return state, attempt
}

func TestAContinuationMovesWithItsRunsOutputToWhereItEndsSooner(t *testing.T) {
	store := landingFixture(t)
	ctx := context.Background()
	first := reserveOn(t, store, "executor")
	if first == nil {
		t.Fatal("train not placed on node")
	}
	runID := first.RunID
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: first.Lease.CoordinationEpoch, RunID: runID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + runID}); err != nil {
		t.Fatal(err)
	}
	sizeOutput(t, store, runID, 1<<30)
	suspendWith(t, store, first, "/kairo/output/ckpt/step-100")
	hog := schedulerExecutionSpec("hog")
	hog.Scope = ScopePath{Project: "hogs", Queue: "q", Task: "hog"}
	hogExecution, _, err := store.SubmitExecution(ctx, hog)
	if err != nil {
		t.Fatal(err)
	}
	if held := reserveOn(t, store, "executor"); held == nil || held.Execution.ID != hogExecution.ID {
		t.Fatalf("hog not placed on node: %+v", held)
	}
	addNode2GPU(t, store)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("the continuation launched on node2 before its run's directory: %+v", got.Execution.ID)
	}
	var continuation string
	if err := store.db.QueryRow(`SELECT id FROM execution_requests WHERE state='waiting' AND input_continuation_ref='/kairo/output/ckpt/step-100'`).Scan(&continuation); err != nil {
		t.Fatal(err)
	}
	if reason, detail := waitOf(t, store, continuation); reason != "output_moving" || !strings.Contains(detail, "from node to node2") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	state, node, storeID, objectID := landingState(t, store, continuation)
	if state != data.LandingPacking || node != "node2" || storeID != "b-scratch" || objectID == "" {
		t.Fatalf("landing %s %s %s %s", state, node, storeID, objectID)
	}
	var estimate string
	if err := store.db.QueryRow(`SELECT estimate_json FROM output_landings WHERE execution_id=$1`, continuation).Scan(&estimate); err != nil || !strings.Contains(estimate, `"to":"node2"`) {
		t.Fatalf("estimate %s %v", estimate, err)
	}
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatal("launched while its directory is packed")
	}
	var moves int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM data_objects WHERE kind='output-move'`).Scan(&moves); err != nil || moves != 1 {
		t.Fatalf("%d moves %v", moves, err)
	}

	orders, err := store.PacksToMake(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	var move *data.PackOrder
	for i := range orders {
		if orders[i].Kind == data.ObjectOutputMove {
			move = &orders[i]
		}
	}
	if move == nil || move.ObjectID != objectID || move.SourceID != runID || move.Identity || move.Path != "D:/kairo/outputs/"+runID {
		t.Fatalf("pack orders %+v", orders)
	}
	packSHA, listSHA := strings.Repeat("ab", 32), strings.Repeat("cd", 32)
	if err = store.RecordPack(ctx, data.PackMade{ObjectID: objectID, ExecutorID: "executor", PackPath: "D:/kairo/packs/" + objectID + ".tar.zst", ManifestPath: "D:/kairo/packs/" + objectID + ".tar.zst.files.tsv",
		PackBytes: 10, ContentBytes: 20, Files: 2, PackSHA256: packSHA, ManifestSHA256: listSHA}); err != nil {
		t.Fatal(err)
	}
	if copies, err := store.CopiesToMake(ctx, "executor"); err != nil || len(copies) != 0 {
		t.Fatalf("a move copied to a durable store: %+v %v", copies, err)
	}
	fetches, err := store.FetchesToMake(ctx, "exec2")
	if err != nil || len(fetches) != 1 {
		t.Fatalf("fetches %+v %v", fetches, err)
	}
	f := fetches[0]
	if f.RunID != runID || f.ObjectID != objectID || f.StoreID != "b-scratch" || f.Source.Addr != "192.0.2.1:7475" || f.Source.Token == "" || f.PackSHA256 != packSHA {
		t.Fatalf("fetch %+v", f)
	}
	if read, err := store.AuthorizePackRead(ctx, "node", objectID, f.Source.Token); err != nil || read.StoreID != "a-scratch" || read.Root != "D:/kairo" {
		t.Fatalf("read %+v %v", read, err)
	}
	if _, err := store.AuthorizePackRead(ctx, "node", objectID, "wrong"); err == nil {
		t.Fatal("a wrong token read the pack")
	}
	if err = store.RecordFetch(ctx, data.FetchMade{ObjectID: objectID, StoreID: "b-scratch", ExecutorID: "exec2", Path: "/srv/kairo-store/inputs/" + objectID, Bytes: 20, RunID: runID}); err == nil {
		t.Fatal("a run's directory recorded outside <root>/outputs")
	}
	if err = store.RecordFetch(ctx, data.FetchMade{ObjectID: objectID, StoreID: "b-scratch", ExecutorID: "exec2", Path: "/srv/kairo-store/outputs/" + runID, Bytes: 20, RunID: runID}); err != nil {
		t.Fatal(err)
	}
	if state, attempt := runOutputRow(t, store, runID, "b-scratch"); state != "active" || attempt != nil {
		t.Fatalf("landed: %s %v", state, attempt)
	}
	if state, _ := runOutputRow(t, store, runID, "a-scratch"); state != "moved" {
		t.Fatalf("left behind: %s", state)
	}
	if state, _, _, _ := landingState(t, store, continuation); state != data.LandingPlaced {
		t.Fatalf("landing %s", state)
	}
	made := data.FetchMade{ObjectID: objectID, StoreID: "b-scratch", ExecutorID: "exec2", Path: "/srv/kairo-store/outputs/" + runID, Bytes: 20, RunID: runID}
	if err = store.RecordFetch(ctx, made); err != nil {
		t.Fatalf("a landing recorded again once placed: %v", err)
	}
	for _, statement := range []string{`UPDATE output_landings SET state='failed' WHERE run_id=$1 AND store_id='b-scratch'`, `UPDATE output_landings SET state='placed' WHERE run_id=$1 AND store_id='b-scratch'`} {
		if _, err = store.testExec(statement, runID); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(statement, "failed") {
			if err = store.RecordFetch(ctx, made); !errors.Is(err, ErrNotFound) {
				t.Fatalf("a landing that failed while its agent was bringing it, recorded: %v", err)
			}
		}
	}

	if got := reserveOn(t, store, "executor"); got != nil {
		t.Fatalf("placed on node: %s", got.Execution.ID)
	}
	observeGPU(t, store, "gpu-1")
	next := reserveOn(t, store, "exec2")
	if next == nil || next.Execution.ID != continuation || next.RunID != runID || next.Store != "b-scratch" {
		t.Fatalf("continuation launch %+v", next)
	}
	if err = store.RecordRunOutput(ctx, data.RunOutput{AttemptID: next.Attempt.ID, LeaseID: next.Lease.ID, Epoch: next.Lease.CoordinationEpoch, RunID: runID,
		StoreID: "b-scratch", ExecutorID: "exec2", Root: "/srv/kairo-store", Path: "/srv/kairo-store/outputs/" + runID}); err != nil {
		t.Fatal(err)
	}
	if _, attempt := runOutputRow(t, store, runID, "b-scratch"); attempt == nil || *attempt != next.Attempt.ID {
		t.Fatalf("its attempt not noted on the directory: %v", attempt)
	}

	if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	orders, err = store.PacksToMake(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	move = nil
	for i := range orders {
		if orders[i].ObjectID == objectID {
			move = &orders[i]
		}
	}
	if move == nil || !move.Drop || !move.DropSource || move.SourceID != runID {
		t.Fatalf("drop orders %+v", orders)
	}
	if err = store.RecordPack(ctx, data.PackMade{ObjectID: objectID, ExecutorID: "executor", Dropped: true, SourceRemoved: true}); err != nil {
		t.Fatal(err)
	}
	if state, _ := runOutputRow(t, store, runID, "a-scratch"); state != "moved" {
		t.Fatalf("left behind after its removal: %s", state)
	}
	var trims int
	if err = store.db.QueryRow(`SELECT COUNT(*) FROM node_trims t JOIN executors x ON x.node_id=t.node_id WHERE x.id='executor' AND t.requested_at IS NOT NULL`).Scan(&trims); err != nil || trims != 1 {
		t.Fatalf("no trim asked for where the moved output was removed: %d %v", trims, err)
	}
	if state, _, _, _ := landingState(t, store, continuation); state != data.LandingDone {
		t.Fatalf("landing %s", state)
	}
}

func TestAContinuationStaysWhereItsRunsOutputIsWhenItFits(t *testing.T) {
	store := landingFixture(t)
	ctx := context.Background()
	first := reserveOn(t, store, "executor")
	runID := first.RunID
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: first.Lease.CoordinationEpoch, RunID: runID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + runID}); err != nil {
		t.Fatal(err)
	}
	suspendWith(t, store, first, "/kairo/output/ckpt/step-1")
	addNode2GPU(t, store)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("placed on node2, away from its run's directory: %s", got.Execution.ID)
	}
	next := reserveOn(t, store, "executor")
	if next == nil || next.RunID != runID || next.Store != "a-scratch" {
		t.Fatalf("continuation %+v", next)
	}
	var landings int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM output_landings`).Scan(&landings); err != nil || landings != 0 {
		t.Fatalf("%d landings %v", landings, err)
	}
}

func TestACheckpointIsNotMovedOffANodeThatCannotStartItsRunForAMoment(t *testing.T) {
	for _, tc := range []struct {
		name         string
		strong       bool
		node2Minutes float64
		moves        int
	}{
		{"node2 free in three hours", false, 180, 0},
		{"node2 free within the hour", false, 20, 1},
		{"strong persistent work keeps its GPU, node2 free in three hours", true, 180, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := landingFixture(t)
			ctx := context.Background()
			c := &planCluster{t: t, store: store, ctx: ctx}
			hog := func(name, node, executorID string) *Launch {
				t.Helper()
				spec := schedulerExecutionSpec(name)
				spec.Scope = ScopePath{Project: "hogs", Queue: "q", Task: name}
				spec.ExecutorSelector = json.RawMessage(`{"node":"` + node + `"}`)
				execution := c.submit(spec)
				launch := c.start(executorID)
				if launch.Execution.ID != execution.ID {
					t.Fatalf("%s started, not %s", launch.Execution.ID, name)
				}
				return launch
			}
			first := reserveOn(t, store, "executor")
			if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: first.Lease.CoordinationEpoch, RunID: first.RunID,
				StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + first.RunID}); err != nil {
				t.Fatal(err)
			}
			sizeOutput(t, store, first.RunID, 1<<30)
			suspendWith(t, store, first, "/kairo/output/ckpt/step-100")
			addNode2GPU(t, store)
			busy := hog("busy", "node2", "exec2")
			c.started(busy, time.Hour)
			at := time.Now().UTC()
			c.progressed(busy.Attempt.ID, at.Add(-20*time.Minute), 100, 120+tc.node2Minutes)
			c.progressed(busy.Attempt.ID, at, 120, 120+tc.node2Minutes)
			if tc.strong {
				hog("server", "node", "executor")
				if _, err := store.testExec(`UPDATE execution_requests SET persistent=TRUE,persistent_strong=TRUE WHERE task_scope_id IN(SELECT id FROM coordination_scopes WHERE external_key='server')`); err != nil {
					t.Fatal(err)
				}
				observeGPU(t, store, "gpu-0")
			} else if _, err := store.testExec(`UPDATE resource_observations SET valid_until='2000-01-01T00:00:00Z' WHERE resource_id='gpu-0'`); err != nil {
				t.Fatal(err)
			}
			if err := store.ReconcileProjectTasks(ctx); err != nil {
				t.Fatal(err)
			}
			if got := c.reserve("exec2"); got != nil {
				t.Fatalf("reserved %s", got.Execution.ID)
			}
			var continuation string
			if err := store.db.QueryRow(`SELECT id FROM execution_requests WHERE state='waiting' AND input_continuation_ref='/kairo/output/ckpt/step-100'`).Scan(&continuation); err != nil {
				t.Fatal(err)
			}
			reason, detail := waitOf(t, store, continuation)
			var landings int
			if err := store.db.QueryRow(`SELECT COUNT(*) FROM output_landings WHERE execution_id=$1 AND node_id='node2'`, continuation).Scan(&landings); err != nil || landings != tc.moves {
				t.Fatalf("%d moves ordered, want %d: %s %s %v", landings, tc.moves, reason, detail, err)
			}
			if want := map[int]string{0: "stale_observation", 1: "output_moving"}[tc.moves]; reason != want {
				t.Fatalf("waits for %s (%s), want %s", reason, detail, want)
			}
		})
	}
}

func checkpointRerun(t *testing.T, submitOnly ...bool) (*Store, string, string) {
	t.Helper()
	store := landingFixture(t)
	ctx := context.Background()
	first := reserveOn(t, store, "executor")
	runID := first.RunID
	epoch := first.Lease.CoordinationEpoch
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: epoch, RunID: runID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + runID}); err != nil {
		t.Fatal(err)
	}
	if err := store.ActivateLaunch(ctx, first.Attempt.ID, first.Lease.ID, epoch, first.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	asked, err := store.CheckpointTask(ctx, "moves", "train", "tester")
	if err != nil || len(asked.Commands) != 1 {
		t.Fatalf("checkpoint: %+v %v", asked, err)
	}
	for _, phase := range []string{"accepted", "checkpointing"} {
		if err = store.AckCommand(ctx, first.Attempt.ID, first.Lease.ID, epoch, asked.Commands[0], phase, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.AckCommand(ctx, first.Attempt.ID, first.Lease.ID, epoch, asked.Commands[0], "checkpointed", json.RawMessage(`{"continuation_ref":"/kairo/output/ckpt/step-7"}`)); err != nil {
		t.Fatal(err)
	}
	finishLaunch(t, store, first, 1)
	if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	orders, err := store.PacksToMake(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	var output string
	for _, o := range orders {
		if o.Kind == data.ObjectOutput && o.SourceID == runID {
			output = o.ObjectID
		}
	}
	if output == "" {
		t.Fatalf("orders %+v", orders)
	}
	if err = store.RecordPack(ctx, data.PackMade{ObjectID: output, ExecutorID: "executor", PackPath: "D:/kairo/packs/" + output + ".tar.zst", ManifestPath: "D:/kairo/packs/" + output + ".tar.zst.files.tsv",
		PackBytes: 10, ContentBytes: 20, Files: 2, PackSHA256: strings.Repeat("ab", 32), ManifestSHA256: strings.Repeat("cd", 32)}); err != nil {
		t.Fatal(err)
	}
	scope := taskScopeID(t, store, "moves", "training", "train")
	if _, err = store.PauseScope(ctx, scope, "tester", "pause-before-rerun"); err != nil {
		t.Fatal(err)
	}
	result, err := store.RerunTaskWith(ctx, "moves", "train", "tester", "from-7", RerunOptions{FromCheckpoint: "latest"})
	if err != nil || len(result.Paused) != 1 || result.Paused[0].Scope != "task" || result.Paused[0].ClosedBy != "tester" {
		t.Fatalf("rerun of a paused task: %+v %v", result.Paused, err)
	}
	if _, err = store.ResumeScope(ctx, scope, "tester"); err != nil {
		t.Fatal(err)
	}
	if len(submitOnly) > 0 && submitOnly[0] {
		if err = store.planProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
		decisions, err := store.pendingOrchestrationDecisions(ctx)
		if err != nil || len(decisions) != 1 {
			t.Fatalf("decisions %+v %v", decisions, err)
		}
		if err = store.submitOrchestrationDecision(ctx, decisions[0]); err != nil {
			t.Fatal(err)
		}
	} else if err = store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var rerun string
	if err = store.db.QueryRow(`SELECT id FROM execution_requests WHERE state='waiting' AND input_continuation_ref='/kairo/output/ckpt/step-7'`).Scan(&rerun); err != nil {
		t.Fatal(err)
	}
	return store, rerun, output
}

func TestARerunFromACheckpointStartsWithTheOutputHoldingIt(t *testing.T) {
	store, rerun, output := checkpointRerun(t)
	ctx := context.Background()
	detail, err := store.GetTaskDetail(ctx, "moves", "train")
	if err != nil {
		t.Fatal(err)
	}
	var shown, from bool
	for _, e := range detail.Executions {
		for _, a := range e.Attempts {
			shown = shown || len(a.Checkpoints) == 1 && a.Checkpoints[0].ContinuationRef == "/kairo/output/ckpt/step-7" && a.Checkpoints[0].Kind == "checkpoint"
		}
		if e.ExecutionID == rerun {
			from = e.FromCheckpoint != nil && e.FromCheckpoint.ContinuationRef == "/kairo/output/ckpt/step-7"
		}
	}
	if !shown || !from {
		t.Fatalf("task show: checkpoint shown %v, rerun from it %v: %+v", shown, from, detail.Executions)
	}
	if state, node, storeID, objectID := landingState(t, store, rerun); state != data.LandingBringing || node != "node" || storeID != "a-scratch" || objectID != output {
		t.Fatalf("landing %s %s %s %s", state, node, storeID, objectID)
	}
	if got := reserveOn(t, store, "executor"); got != nil {
		t.Fatal("the rerun launched before the output holding its checkpoint")
	}
	if reason, detail := waitOf(t, store, rerun); reason != "output_moving" || !strings.Contains(detail, "holds its checkpoint") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	fetches, err := store.FetchesToMake(ctx, "executor")
	if err != nil || len(fetches) != 1 || fetches[0].RunID != rerun || !fetches[0].Source.Local || fetches[0].Source.StoreID != "a-scratch" {
		t.Fatalf("fetches %+v %v", fetches, err)
	}
	if err = store.RecordFetch(ctx, data.FetchMade{ObjectID: output, StoreID: "a-scratch", ExecutorID: "executor", Path: "D:/kairo/outputs/" + rerun, Bytes: 20, RunID: rerun}); err != nil {
		t.Fatal(err)
	}
	if state, _, _, _ := landingState(t, store, rerun); state != data.LandingDone {
		t.Fatalf("landing %s", state)
	}
	observeGPU(t, store, "gpu-0")
	next := reserveOn(t, store, "executor")
	if next == nil || next.Execution.ID != rerun || next.RunID != rerun || next.Store != "a-scratch" {
		t.Fatalf("rerun launch %+v", next)
	}
}

func TestARerunFromACheckpointIsNotPlannedBeforeItsLanding(t *testing.T) {
	store, rerun, _ := checkpointRerun(t, true)
	ctx := context.Background()
	if state, node, _, _ := landingState(t, store, rerun); state != data.LandingWaiting || node != "node" {
		t.Fatalf("the landing, once the rerun is submitted and before landings are reconciled: %s %s", state, node)
	}
	if _, err := store.testExec(`DELETE FROM output_landings WHERE execution_id=$1`, rerun); err != nil {
		t.Fatal(err)
	}
	observeGPU(t, store, "gpu-0")
	if got := reserveOn(t, store, "executor"); got != nil {
		t.Fatal("a rerun whose landing is not ordered launched with an empty output")
	}
	if reason, detail := waitOf(t, store, rerun); reason != "output_moving" || !strings.Contains(detail, "yet to be ordered") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	if state, _, _, _ := landingState(t, store, rerun); state != data.LandingBringing {
		t.Fatalf("the landing ordered again: %s", state)
	}
}

func TestALandingIsNotPutOnAFilesystemThatCannotKeepOwners(t *testing.T) {
	store, rerun, _ := checkpointRerun(t, true)
	ctx := context.Background()
	addTestDisk(t, store, "node", "E:")
	spec := storesSpec(
		machine.Store{ID: "0-exfat", Class: machine.StoreVolatile, Node: "node", Root: "E:/kairo", Filesystem: "E:"},
		machine.Store{ID: "a-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "b-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
	)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "node2"})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE nodes SET attributes_json=jsonb_set(COALESCE(NULLIF(attributes_json,''),'{}')::jsonb,'{unowned_filesystems}','"e:"')::text WHERE id='node'`); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	if state, _, storeID, _ := landingState(t, store, rerun); state != data.LandingBringing || storeID != "a-scratch" {
		t.Fatalf("landing %s on %s, not on the store whose filesystem keeps owners", state, storeID)
	}
}

func TestAStayingContinuationSaysWhenItWouldEndOnEachOtherNode(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	est := moveEstimate{declined: []string{"node3: no room for its output (40.0 GiB)"}, Nodes: []nodeEstimate{
		{Node: "home", known: true, start: now, finish: now.Add(2 * time.Hour)},
		{Node: "node2", known: true, start: now.Add(time.Hour), finish: now.Add(115 * time.Minute)},
		{Node: "node4"},
	}}
	if got, want := stayedReasons(est, "home", now), "node3: no room for its output (40.0 GiB); node2: it would end there in about 1h55m, here in about 2h00m; node4: when it could start there is not known"; got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
	est = moveEstimate{Nodes: []nodeEstimate{
		{Node: "home", Unavailable: "owner_use"},
		{Node: "node2", known: true, start: now.Add(3 * time.Hour), finish: now.Add(5 * time.Hour), TransferSeconds: 600},
	}}
	if got, want := stayedReasons(est, "home", now), "node2: it would start there in about 3h00m"; got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
	if got, want := stayedReasons(moveEstimate{Nodes: []nodeEstimate{{Node: "home", known: true, finish: now.Add(time.Hour)}}}, "home", now), "no live executor on another node matches its executor labels"; got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
}

func TestBestMoveNeedsAGain(t *testing.T) {
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	node := func(name string, after time.Duration, known bool) nodeEstimate {
		return nodeEstimate{Node: name, start: now, finish: now.Add(after), known: known}
	}
	later := func(name string, start, after time.Duration) nodeEstimate {
		return nodeEstimate{Node: name, start: now.Add(start), finish: now.Add(after), known: true}
	}
	for _, c := range []struct {
		name  string
		nodes []nodeEstimate
		want  string
	}{
		{"home soonest", []nodeEstimate{node("home", time.Hour, true), node("b", 2*time.Hour, true)}, ""},
		{"a little sooner", []nodeEstimate{node("home", time.Hour, true), node("b", 55*time.Minute, true)}, ""},
		{"less than a tenth", []nodeEstimate{node("home", 10*time.Hour, true), node("b", 9*time.Hour+30*time.Minute, true)}, ""},
		{"enough sooner", []nodeEstimate{node("home", 5*time.Hour, true), node("b", 4*time.Hour, true), node("c", 4*time.Hour+30*time.Minute, true)}, "b"},
		{"home not known", []nodeEstimate{node("home", 0, false), node("b", 3*time.Hour, true)}, "b"},
		{"home not known, b starts within the hour", []nodeEstimate{node("home", 0, false), later("b", 50*time.Minute, 2*time.Hour)}, "b"},
		{"home not known, b starts in 22 hours", []nodeEstimate{node("home", 0, false), later("b", 22*time.Hour+46*time.Minute, 22*time.Hour+47*time.Minute)}, ""},
		{"home not known, b idle but its inputs take two hours to arrive", []nodeEstimate{node("home", 0, false), {Node: "b", TransferSeconds: 7200, start: now, finish: now.Add(3 * time.Hour), known: true}}, ""},
		{"home not known, b's inputs take 50 min to arrive", []nodeEstimate{node("home", 0, false), {Node: "b", TransferSeconds: 3000, start: now, finish: now.Add(3 * time.Hour), known: true}}, "b"},
		{"home cannot run it, b starts in 22 hours", []nodeEstimate{later("b", 22*time.Hour, 23*time.Hour)}, "b"},
		{"home cannot run it", []nodeEstimate{node("b", 3*time.Hour, true)}, "b"},
		{"none known", []nodeEstimate{node("home", 0, false), node("b", 0, false)}, ""},
		{"home not known, b ends soonest but starts past the hour, c starts within it", []nodeEstimate{node("home", 0, false), later("b", 70*time.Minute, 80*time.Minute), later("c", 5*time.Minute, 95*time.Minute)}, "c"},
	} {
		got, ok := bestMove(c.nodes, "home", now, 0)
		if got != c.want || ok != (c.want != "") {
			t.Errorf("%s: %q %v, want %q", c.name, got, ok, c.want)
		}
	}
	slow := []nodeEstimate{node("home", 0, false), {Node: "b", TransferSeconds: 7200, start: now, finish: now.Add(3 * time.Hour), known: true}}
	if got, ok := bestMove(slow, "home", now, 2*time.Hour+time.Minute); !ok || got != "b" {
		t.Errorf("home not known for longer than b's inputs take to arrive: %q %v, want b", got, ok)
	}
	if got := expectedEnd(now, now, 2*time.Minute, 4*time.Hour, 2); !got.Equal(now.Add(2*time.Minute + 2*time.Hour)) {
		t.Fatalf("end %s", got)
	}
	if got := expectedEnd(now, now.Add(time.Hour), 2*time.Minute, time.Hour, 0); !got.Equal(now.Add(2 * time.Hour)) {
		t.Fatalf("end %s", got)
	}
}

func TestTransferTimeUsesTheMeasuredPath(t *testing.T) {
	m := &planModel{perf: &nodePerf{Links: map[[2]string]float64{linkKey("b", "a"): 50e6}}}
	if got := m.transferTime(1e9, "a", "b"); got != time.Duration((1e9/50e6*1.25+30)*float64(time.Second)) {
		t.Fatalf("measured: %s", got)
	}
	if got := m.transferTime(1e9, "a", "c"); got != time.Duration((1e9/plan.DefaultLinkBytesPerSecond*1.25+30)*float64(time.Second)) {
		t.Fatalf("unmeasured: %s", got)
	}
}

func TestACheckpointLandingThatFailedBringingIsBroughtTheSecondTime(t *testing.T) {
	store, rerun, output := checkpointRerun(t)
	ctx := context.Background()
	if state, _, _, objectID := landingState(t, store, rerun); state != data.LandingBringing || objectID != output {
		t.Fatalf("landing %s %s", state, objectID)
	}
	if err := store.RefuseFetch(ctx, data.FetchRefused{ObjectID: output, StoreID: "a-scratch", ExecutorID: "executor", FreeBytes: 10, NeedBytes: 900, LeaveBytes: 100}); err != nil {
		t.Fatal(err)
	}
	past := func(column string, ago time.Duration) {
		t.Helper()
		if _, err := store.testExec(`UPDATE output_landings SET `+column+`=$1 WHERE execution_id=$2`, time.Now().UTC().Add(-ago).Format(time.RFC3339Nano), rerun); err != nil {
			t.Fatal(err)
		}
	}
	past("problem_at", 20*time.Minute)
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	if state, _, _, _ := landingState(t, store, rerun); state != data.LandingFailed {
		t.Fatalf("first try: landing %s", state)
	}
	if got := reserveOn(t, store, "executor"); got != nil {
		t.Fatal("the rerun launched without the output holding its checkpoint")
	}
	if reason, detail := waitOf(t, store, rerun); reason != "output_unavailable" || !strings.Contains(detail, "no room on a-scratch") {
		t.Fatalf("wait after the first try %s %s", reason, detail)
	}
	past("retry_at", time.Minute)
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	var problem, problemAt string
	var tries int
	if err := store.db.QueryRow(`SELECT COALESCE(problem,''),COALESCE(problem_at,''),tries FROM output_landings WHERE execution_id=$1`, rerun).Scan(&problem, &problemAt, &tries); err != nil {
		t.Fatal(err)
	}
	if state, node, storeID, objectID := landingState(t, store, rerun); state != data.LandingBringing || node != "node" || storeID != "a-scratch" || objectID != output || problem != "" || problemAt != "" || tries != 1 {
		t.Fatalf("second try: landing %s %s %s %s, problem %q at %q, tries %d", state, node, storeID, objectID, problem, problemAt, tries)
	}
	fetches, err := store.FetchesToMake(ctx, "executor")
	if err != nil || len(fetches) != 1 || fetches[0].RunID != rerun || fetches[0].ObjectID != output {
		t.Fatalf("fetches %+v %v", fetches, err)
	}
	if err = store.RecordFetch(ctx, data.FetchMade{ObjectID: output, StoreID: "a-scratch", ExecutorID: "executor", Path: "D:/kairo/outputs/" + rerun, Bytes: 20, RunID: rerun}); err != nil {
		t.Fatal(err)
	}
	if state, _, _, _ := landingState(t, store, rerun); state != data.LandingDone {
		t.Fatalf("landing %s", state)
	}
	observeGPU(t, store, "gpu-0")
	if next := reserveOn(t, store, "executor"); next == nil || next.Execution.ID != rerun || next.Store != "a-scratch" {
		t.Fatalf("rerun launch %+v", next)
	}
}

func TestAContinuationWhoseMoveFailedMayMoveElsewhere(t *testing.T) {
	store := landingFixture(t)
	ctx := context.Background()
	first := reserveOn(t, store, "executor")
	if first == nil {
		t.Fatal("train not placed on node")
	}
	runID := first.RunID
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: first.Lease.CoordinationEpoch, RunID: runID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + runID}); err != nil {
		t.Fatal(err)
	}
	sizeOutput(t, store, runID, 1<<30)
	suspendWith(t, store, first, "/kairo/output/ckpt/step-100")
	hog := schedulerExecutionSpec("hog")
	hog.Scope = ScopePath{Project: "hogs", Queue: "q", Task: "hog"}
	if _, _, err := store.SubmitExecution(ctx, hog); err != nil {
		t.Fatal(err)
	}
	if held := reserveOn(t, store, "executor"); held == nil {
		t.Fatal("hog not placed on node")
	}
	addNode2GPU(t, store)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	var continuation string
	if err := store.db.QueryRow(`SELECT id FROM execution_requests WHERE state='waiting' AND input_continuation_ref='/kairo/output/ckpt/step-100'`).Scan(&continuation); err != nil {
		t.Fatal(err)
	}
	state, node, _, firstObject := landingState(t, store, continuation)
	if state != data.LandingPacking || node != "node2" {
		t.Fatalf("landing %s %s", state, node)
	}
	if _, err := store.testExec(`UPDATE output_landings SET state='failed',problem='not brought within 1 h of when it was ordered' WHERE execution_id=$1`, continuation); err != nil {
		t.Fatal(err)
	}
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	if state, node, _, _ := landingState(t, store, continuation); state != data.LandingFailed || node != "node2" {
		t.Fatalf("moved again onto the node its move failed to: %s %s", state, node)
	}

	if err := store.UpsertNode(ctx, Node{ID: "node3", Name: "node3", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "exec3", NodeID: "node3", Kind: "local", Attributes: json.RawMessage(`{"environment":"wsl2","pack_addr":"192.0.2.3:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "node3", "/")
	if err := store.UpsertProvider(ctx, "gpu-provider-3", "node3", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-3", NodeID: "node3", ProviderID: "gpu-provider-3", Kind: "gpu", StableIdentity: "GPU-3", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	spec := storesSpec(
		machine.Store{ID: "a-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "b-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
		machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Node: "node3", Root: "/srv/kairo-store", Filesystem: "/"},
	)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "node2", GPUs: []string{"GPU-1"}}, machine.Node{ID: "node3", GPUs: []string{"GPU-3"}})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	observeGPU(t, store, "gpu-1")
	observeGPU(t, store, "gpu-3")
	if got := reserveOn(t, store, "exec3"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	state, node, storeID, objectID := landingState(t, store, continuation)
	if state != data.LandingPacking || node != "node3" || storeID != "c-scratch" || objectID == "" || objectID == firstObject {
		t.Fatalf("a continuation whose move failed, with another node free: landing %s %s %s %s", state, node, storeID, objectID)
	}
	if reason, detail := waitOf(t, store, continuation); reason != "output_moving" || !strings.Contains(detail, "from node to node3") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	var problem *string
	if err := store.db.QueryRow(`SELECT problem FROM output_landings WHERE execution_id=$1`, continuation).Scan(&problem); err != nil || problem != nil {
		t.Fatalf("the failed move's problem kept: %v %v", problem, err)
	}
}

func TestALandingHoldsTheGPUThatFreesForItOnArrival(t *testing.T) {
	stamp := time.Now().UTC()
	known := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	m := &planModel{stamp: stamp,
		gpus:      map[string][]planGPU{"b": {{id: "GPU-B", nodeID: "b", device: "GPU-B", fresh: true, total: known(24 * gib), free: known(24 * gib)}}},
		devices:   map[string]*planDevice{"GPU-B": {lease: "lea_run"}},
		leases:    map[string]*planLease{"lea_run": {id: "lea_run", nodeID: "b", label: "run", devices: []string{"GPU-B"}}},
		leaseIDs:  []string{"lea_run"},
		leaseEnds: map[string]time.Time{"lea_run": stamp.Add(20 * time.Minute)},
	}
	p := newPlanner(m, false)
	ranks := []planRank{{demand: planDemand{gpus: []gpuDemand{{count: 1, policy: conflictPolicy{External: "wait", Unattributed: "wait", Stale: "wait"}}}}}}
	continuation := func(id string) *planCandidate {
		c := &planCandidate{endsIn: 2 * time.Hour}
		c.execution.ID = id
		return c
	}
	first, second := continuation("exe_first"), continuation("exe_second")
	on := planExecutor{nodeID: "b"}
	if start, known, possible := p.expectedStart(second, ranks, on); !possible || !known || !start.Equal(stamp.Add(20*time.Minute)) {
		t.Fatalf("before any landing: start %v known %v possible %v", start, known, possible)
	}
	p.holdForLanding(first, ranks, &landingView{node: "b", bytes: 1 << 20, created: stamp}, stamp.Add(m.transferTime(1<<20, "a", "b")))
	if start, known, _ := p.expectedStart(second, ranks, on); known && start.Before(stamp.Add(20*time.Minute+2*time.Hour)) {
		t.Fatalf("another continuation expected to start on b at %v, on the GPU freeing for the first one's landing", start.Sub(stamp))
	}
}

func TestAHoldForLandingOrInputsIsNotLostToAHoldBeginningAfterTheWorkWouldEnd(t *testing.T) {
	stamp := time.Now().UTC()
	known := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	ranks := []planRank{{demand: planDemand{gpus: []gpuDemand{{count: 1, policy: conflictPolicy{External: "wait", Unattributed: "wait", Stale: "wait"}}}}}}
	candidate := func(id string) *planCandidate {
		c := &planCandidate{endsIn: time.Hour}
		c.execution.ID = id
		return c
	}
	for _, how := range []string{"landing", "inputs"} {
		m := &planModel{stamp: stamp,
			gpus:    map[string][]planGPU{"b": {{id: "GPU-B", nodeID: "b", device: "GPU-B", fresh: true, total: known(24 * gib), free: known(24 * gib)}}},
			devices: map[string]*planDevice{"GPU-B": {}},
			leases:  map[string]*planLease{},
		}
		p := newPlanner(m, false)
		later := m.fit("b", ranks[0].demand, newOverlay(), noneFreed)
		if !later.ok {
			t.Fatalf("%s: the GPU does not fit at all", how)
		}
		p.holds = append(p.holds, planHold{from: stamp.Add(5 * time.Hour), fit: later, by: "exe_later"})
		held := candidate("exe_held")
		switch how {
		case "landing":
			p.holdForLanding(held, ranks, &landingView{node: "b", bytes: 1 << 20, created: stamp}, stamp.Add(m.transferTime(1<<20, "a", "b")))
		case "inputs":
			p.holdForInputs(held, ranks, "b", []nodeEstimate{{Node: "b", start: stamp, known: true}})
		}
		if h := p.holds[len(p.holds)-1]; h.by != "exe_held" || !h.fit.ok {
			t.Fatalf("%s: the hold for an hour's work starting now holds nothing, for a hold beginning in 5 h: %+v", how, h)
		}
		if start, known, _ := p.expectedStart(candidate("exe_other"), ranks, planExecutor{nodeID: "b"}); known && start.Equal(stamp) {
			t.Fatalf("%s: other work expected to start now on the GPU held for exe_held", how)
		}
	}
}

func TestAContinuationKeptOnItsOutputsNodeSaysWhyAnotherNodeWasNotTaken(t *testing.T) {
	store := landingFixture(t)
	ctx := context.Background()
	first := reserveOn(t, store, "executor")
	if first == nil {
		t.Fatal("train not placed on node")
	}
	runID := first.RunID
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: first.Lease.CoordinationEpoch, RunID: runID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + runID}); err != nil {
		t.Fatal(err)
	}
	sizeOutput(t, store, runID, 1<<30)
	addNode2GPU(t, store)
	total, free := int64(1<<40), int64(900<<30)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "b-scratch", ExecutorID: "exec2", Root: "/srv/kairo-store", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	serve := persistentStrong(schedulerExecutionSpec("serve"))
	serve.Scope = ScopePath{Project: "serves", Queue: "q", Task: "serve"}
	if _, _, err := store.SubmitExecution(ctx, serve); err != nil {
		t.Fatal(err)
	}
	if held := reserveOn(t, store, "exec2"); held == nil {
		t.Fatal("serve not placed on node2")
	}
	suspendWith(t, store, first, "/kairo/output/ckpt/step-100")
	hog := schedulerExecutionSpec("hog")
	hog.Scope = ScopePath{Project: "hogs", Queue: "q", Task: "hog"}
	if _, _, err := store.SubmitExecution(ctx, hog); err != nil {
		t.Fatal(err)
	}
	if held := reserveOn(t, store, "executor"); held == nil {
		t.Fatal("hog not placed on node")
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	var continuation string
	if err := store.db.QueryRow(`SELECT id FROM execution_requests WHERE state='waiting' AND input_continuation_ref='/kairo/output/ckpt/step-100'`).Scan(&continuation); err != nil {
		t.Fatal(err)
	}
	if _, detail := waitOf(t, store, continuation); !strings.Contains(detail, "where its run's output directory (its checkpoint) is (not moved: node2: ") || !strings.Contains(detail, "serves/serve") {
		t.Fatalf("the wait does not say that node2 is held by the serve: %q", detail)
	}
}

func TestAContinuationIsNotMovedToANodeWithoutRoomForItsRunsOutput(t *testing.T) {
	store := landingFixture(t)
	ctx := context.Background()
	first := reserveOn(t, store, "executor")
	if first == nil {
		t.Fatal("train not placed on node")
	}
	runID := first.RunID
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: first.Attempt.ID, LeaseID: first.Lease.ID, Epoch: first.Lease.CoordinationEpoch, RunID: runID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + runID}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE run_outputs SET bytes=$1 WHERE run_id=$2`, int64(40<<30), runID); err != nil {
		t.Fatal(err)
	}
	suspendWith(t, store, first, "/kairo/output/ckpt/step-100")
	hog := schedulerExecutionSpec("hog")
	hog.Scope = ScopePath{Project: "hogs", Queue: "q", Task: "hog"}
	if _, _, err := store.SubmitExecution(ctx, hog); err != nil {
		t.Fatal(err)
	}
	if held := reserveOn(t, store, "executor"); held == nil {
		t.Fatal("hog not placed on node")
	}
	observe := func(free int64) {
		t.Helper()
		total := int64(1 << 40)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "b-scratch", ExecutorID: "exec2", Root: "/srv/kairo-store", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
	observe(10 << 30)
	addNode2GPU(t, store)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	var continuation string
	if err := store.db.QueryRow(`SELECT id FROM execution_requests WHERE state='waiting' AND input_continuation_ref='/kairo/output/ckpt/step-100'`).Scan(&continuation); err != nil {
		t.Fatal(err)
	}
	var landings int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM output_landings WHERE execution_id=$1`, continuation).Scan(&landings); err != nil || landings != 0 {
		t.Fatalf("a 40 GiB output moved to a node with 10 GiB free: %d landings %v", landings, err)
	}
	if _, detail := waitOf(t, store, continuation); !strings.Contains(detail, "where its run's output directory (its checkpoint) is (not moved: node2: no room for its output") {
		t.Fatalf("the wait does not say why node2 was not moved to: %q", detail)
	}
	observe(900 << 30)
	observeGPU(t, store, "gpu-1")
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched %s", got.Execution.ID)
	}
	if state, node, _, _ := landingState(t, store, continuation); state != data.LandingPacking || node != "node2" {
		t.Fatalf("with room on node2: landing %s %s", state, node)
	}
}

func TestALandingIsNotPutOnAStoreThatCannotBeUsedOrHasNoRoomForIt(t *testing.T) {
	store, rerun, _ := checkpointRerun(t, true)
	ctx := context.Background()
	addTestDisk(t, store, "node", "E:")
	spec := storesSpec(
		machine.Store{ID: "0-broken", Class: machine.StoreVolatile, Node: "node", Root: "E:/kairo", Filesystem: "E:"},
		machine.Store{ID: "a-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "b-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
	)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "node2"})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	total, none, plenty := int64(100<<30), int64(0), int64(90<<30)
	for _, o := range []data.StoreObservation{
		{StoreID: "0-broken", ExecutorID: "executor", Root: "E:/kairo", Usable: false, TotalBytes: &total, FreeBytes: &plenty},
		{StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &none},
	} {
		if err := store.RecordStoreObservation(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.ReconcileOutputLandings(ctx); err != nil {
		t.Fatal(err)
	}
	if state, _, storeID, _ := landingState(t, store, rerun); state != data.LandingWaiting || storeID != "" {
		t.Fatalf("landing %s on %q, with one store that cannot be used and the other full", state, storeID)
	}
	var problem string
	if err := store.db.QueryRow(`SELECT COALESCE(problem,'') FROM output_landings WHERE execution_id=$1`, rerun).Scan(&problem); err != nil || !strings.Contains(problem, "no usable volatile store on node has room") {
		t.Fatalf("problem %q %v", problem, err)
	}
}
