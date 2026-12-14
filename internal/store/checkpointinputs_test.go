package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"kairo/internal/datainput"
	"kairo/internal/id"
	"kairo/internal/machine"
	"kairo/internal/store/data"
)

const checkpointTrainSpec = `schema_version = 1
[project]
name = "evals"
[[tasks]]
name = "train"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "train.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2" }
`

func checkpointEvalSpec(checkpoint string) string {
	return checkpointTrainSpec + `[[tasks]]
name = "eval"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "eval.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.inputs]]
name = "model"
task = "train"
checkpoint = "` + checkpoint + `"
`
}

func TestATaskAtACheckpointIsReadAsItsSnapshotsUpToIt(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertNode(ctx, Node{ID: "remote", Name: "remote", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "remote-exec", NodeID: "remote", Kind: "linux", Attributes: json.RawMessage(`{"pack_addr":"10.0.0.2:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "remote", "/")
	declareTestStore(t, store,
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "executor", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "z-durable", Class: machine.StoreDurable, Node: "remote", Root: "/srv/durable", Filesystem: "/"},
	)
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointTrainSpec)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	train := authorizeNext(t, store)
	var projectID string
	if err := store.db.QueryRowContext(ctx, `SELECT project_scope_id FROM execution_requests WHERE id=$1`, train.Execution.ID).Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointEvalSpec("latest"))); err == nil || !strings.Contains(err.Error(), "task train has no checkpoint with a snapshot yet") {
		t.Fatalf("a checkpoint input of a task with none: %v", err)
	}
	checkpoint := id.New("cmd")
	if _, err := store.testExec(`INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at)
		VALUES($1,$2,$3,$4,$5,'checkpoint','operator_checkpoint','test','checkpointed',$6,$6)`,
		checkpoint, train.Execution.ID, train.Attempt.ID, train.Lease.ID, train.Lease.CoordinationEpoch, now()); err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("ab", 32)
	for _, s := range []struct {
		id, store string
		seq       string
		files     int
	}{{"obj_s1", "z-durable", "1", 2}, {"obj_s2", "e-durable", "2", 0}, {"obj_s3", "e-durable", "3", 1}} {
		insertPacked(t, store, s.id, "executor", "d-scratch", "D:/kairo", sha)
		if _, err := store.testExec(`UPDATE data_objects SET kind='run-snapshot',source_id=$2,project_scope_id=$3,files=$4,lifecycle='durable',present_listed=true,source_state='evicted' WHERE id=$1`,
			s.id, train.RunID+"~"+s.seq, projectID, s.files); err != nil {
			t.Fatal(err)
		}
		root := "E:/kairo"
		if s.store == "z-durable" {
			root = "/srv/durable"
		}
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
			VALUES($1,$2,'executor',$3,'202611','verified',$4,$4,$4)`, s.id, s.store, root, now()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`UPDATE data_objects SET checkpoint_command_id=$1 WHERE id='obj_s3'`, checkpoint); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointEvalSpec("cmd_"+strings.Repeat("0", 32)))); err == nil || !strings.Contains(err.Error(), "is not a checkpoint of task train") {
		t.Fatalf("a checkpoint input of another command: %v", err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET dropped_at=$1 WHERE id='obj_s1'`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointEvalSpec(checkpoint))); err == nil || !strings.Contains(err.Error(), "snapshot ~1 (obj_s1) of its run was dropped") {
		t.Fatalf("a checkpoint whose earlier snapshot was dropped: %v", err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET dropped_at=NULL WHERE id='obj_s1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET present_listed=false WHERE id='obj_s3'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointEvalSpec(checkpoint))); err == nil || !strings.Contains(err.Error(), "does not list every file") {
		t.Fatalf("a checkpoint whose snapshot lists no file: %v", err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET present_listed=true WHERE id='obj_s3'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointEvalSpec("latest"))); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var inputsJSON string
	if err := store.db.QueryRowContext(ctx, `SELECT e.inputs_json FROM execution_requests e JOIN orchestration_task_executions o ON o.execution_id=e.id
		JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id WHERE t.name='eval'`).Scan(&inputsJSON); err != nil {
		t.Fatal(err)
	}
	var inputs []datainput.Input
	if err := json.Unmarshal([]byte(inputsJSON), &inputs); err != nil || len(inputs) != 1 || inputs[0].Checkpoint != checkpoint {
		t.Fatalf("latest is not fixed to the checkpoint at submission: %s %v", inputsJSON, err)
	}
	if why, err := data.InputsUnendedTx(ctx, store.db, projectID, sql.NullString{String: inputsJSON, Valid: true}); err != nil || why != "" {
		t.Fatalf("a checkpoint input waits for its task to end: %q %v", why, err)
	}
	declared, err := data.DeclaredStores(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	src, err := data.InputSourceTx(ctx, store.db, declared, projectID, inputs[0])
	if err != nil {
		t.Fatal(err)
	}
	wait := func(want string) {
		t.Helper()
		if why, err := data.InputsWaitTx(ctx, store.db, declared, projectID, `{"node":"node"}`, inputsJSON); err != nil || !strings.Contains(why, want) {
			t.Fatalf("wait %q %v, want %q (source %+v)", why, err, want, src)
		}
	}
	wait("the agent on node cannot bring a checkpoint's snapshots yet")
	var placed int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM object_placements WHERE object_id='obj_s3'`).Scan(&placed); err != nil || placed != 0 {
		t.Fatalf("a checkpoint's snapshot ordered to an agent that cannot bring its chain: %d %v", placed, err)
	}
	if need, err := data.FetchNeedTx(ctx, store.db, "obj_s3"); err != nil || need != 20 {
		t.Fatalf("to bring the checkpoint's output %d %v", need, err)
	}
	for _, id := range []string{"obj_s1", "obj_s3"} {
		if why, err := data.PinnedSourceTx(ctx, store.db, id); err != nil || !strings.Contains(why, "reads it") {
			t.Fatalf("%s, needed for the checkpoint read, is not pinned: %q %v", id, why, err)
		}
	}
	total, free := int64(1000), int64(500)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-scratch", ExecutorID: "executor", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	before, _, err := data.NodeRoomTx(ctx, store.db, declared, "node")
	if err != nil || !before.Known {
		t.Fatalf("room on node %+v %v", before, err)
	}
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES('obj_s3','d-scratch','executor','D:/kairo','D:/kairo/inputs/obj_s3','fetching',$1,$1) ON CONFLICT DO NOTHING`, now()); err != nil {
		t.Fatal(err)
	}
	if after, _, err := data.NodeRoomTx(ctx, store.db, declared, "node"); err != nil || before.Free-after.Free != 20 {
		t.Fatalf("a checkpoint's chain being brought takes %d bytes of node's room, not its 20 %v", before.Free-after.Free, err)
	}
	if orders, err := store.FetchesToMake(ctx, "executor"); err != nil || len(orders) != 0 {
		t.Fatalf("a checkpoint's snapshot handed to an agent that cannot bring its chain: %+v %v", orders, err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "remote-exec", NodeID: "remote", Kind: "linux", Attributes: json.RawMessage(`{"pack_addr":"10.0.0.2:7475"}`), Enabled: true, SnapshotChains: true}); err != nil {
		t.Fatal(err)
	}
	var declares bool
	if err := store.db.QueryRowContext(ctx, `SELECT snapshot_chains FROM executors WHERE id='remote-exec'`).Scan(&declares); err != nil || !declares {
		t.Fatalf("an agent's declaration not kept: %v %v", declares, err)
	}
	if _, err := store.testExec(`UPDATE executors SET snapshot_chains=true WHERE id='executor'`); err != nil {
		t.Fatal(err)
	}
	wait("being brought to node")
	orders, err := store.FetchesToMake(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	if len(orders) != 1 || orders[0].ObjectID != "obj_s3" || !orders[0].Source.Local || !orders[0].PresentListed || len(orders[0].Chain) != 1 {
		t.Fatalf("fetch orders %+v", orders)
	}
	part := orders[0].Chain[0]
	if part.ObjectID != "obj_s1" || part.PackBytes != 100 || part.ContentBytes != 10 || part.PackSHA256 != sha || part.Source.Local || part.Source.Addr != "10.0.0.2:7475" ||
		part.Source.StoreID != "z-durable" || !strings.HasPrefix(part.Source.Token, "kairo_fetch_") {
		t.Fatalf("chain part %+v", part)
	}
	read, err := store.AuthorizePackRead(ctx, "remote", "obj_s1", part.Source.Token)
	if err != nil || read.StoreID != "z-durable" || read.Root != "/srv/durable" || read.Month != "202611" {
		t.Fatalf("the part read %+v %v", read, err)
	}
	if _, err := store.AuthorizePackRead(ctx, "remote", "obj_s3", part.Source.Token); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a part's token reads the head: %v", err)
	}
	if err := store.RecordFetch(ctx, data.FetchMade{ObjectID: "obj_s3", StoreID: "d-scratch", ExecutorID: "executor", Path: "D:/kairo/inputs/obj_s3", Bytes: 20}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AuthorizePackRead(ctx, "remote", "obj_s1", part.Source.Token); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a part's token reads after the fetch: %v", err)
	}
	insertPacked(t, store, "obj_out", "executor", "d-scratch", "D:/kairo", sha)
	if _, err := store.testExec(`UPDATE data_objects SET source_id=$1,project_scope_id=$2 WHERE id='obj_out'`, train.RunID, projectID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
		VALUES('obj_out','e-durable','executor','E:/kairo','202611','verified',$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO checkpoint_removals(command_id,run_id,store_id,executor_id,path,state,created_at,updated_at)
		VALUES($1,$2,'d-scratch','executor','ckpt','removed',$3,$3)`, checkpoint, train.RunID, now()); err != nil {
		t.Fatal(err)
	}
	insertPacked(t, store, "obj_s4", "executor", "d-scratch", "D:/kairo", sha)
	if _, err := store.testExec(`UPDATE data_objects SET kind='run-snapshot',source_id=$1,project_scope_id=$2 WHERE id='obj_s4'`, train.RunID+"~4", projectID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
		VALUES('obj_s4','e-durable','executor','E:/kairo','202611','verified',$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CopiesToMake(ctx, "executor"); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]bool{"obj_s1": false, "obj_s2": false, "obj_s3": false, "obj_s4": true} {
		var dropped bool
		if err := store.db.QueryRowContext(ctx, `SELECT dropped_at IS NOT NULL FROM data_objects WHERE id=$1`, id).Scan(&dropped); err != nil || dropped != want {
			t.Fatalf("%s, its run's output copied and its checkpoint removed: dropped %v, want %v (the snapshots an execution reads stay) %v", id, dropped, want, err)
		}
	}
}

func TestAnHourOldFetchOfACheckpointsChainMovesToAStoreThatHoldsTheWholeChain(t *testing.T) {
	need, head, storeID := hourOldChainFetch(t, nil)
	if storeID != "f-scratch" {
		t.Fatalf("an hour-old fetch of a chain needing %d, with room for its head (%d) only, stayed on %s", need, head, storeID)
	}
}

func TestAnHourOldFetchIsNotMovedToAStoreWhoseRoomIsKeptForStreamFiles(t *testing.T) {
	need, _, storeID := hourOldChainFetch(t, func(store *Store, executionID string, need int64) {
		body, err := json.Marshal(streamOf("https://example.org/corpus", 200*need))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`UPDATE execution_requests SET streams_json=$2 WHERE id=$1`, executionID, string(body)); err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`UPDATE leases SET store_id='f-scratch' WHERE execution_id=$1`, executionID); err != nil {
			t.Fatal(err)
		}
	})
	if storeID != "d-scratch" {
		t.Fatalf("an hour-old fetch needing %d moved to %s, whose room is kept for stream files of a running execution", need, storeID)
	}
}

func hourOldChainFetch(t *testing.T, before func(store *Store, executionID string, need int64)) (int64, int64, string) {
	t.Helper()
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	addTestDisk(t, store, "node", "F:")
	ctx := context.Background()
	declareTestStore(t, store,
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "f-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "F:/kairo", Filesystem: "F:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "executor", Root: "E:/kairo", Filesystem: "D:"},
	)
	if _, err := store.ApplyProject(ctx, projectSpec(t, checkpointTrainSpec)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	train := authorizeNext(t, store)
	var projectID string
	if err := store.db.QueryRowContext(ctx, `SELECT project_scope_id FROM execution_requests WHERE id=$1`, train.Execution.ID).Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("ab", 32)
	for _, s := range []struct {
		id, seq string
		files   int
	}{{"obj_s1", "1", 2}, {"obj_s2", "2", 0}, {"obj_s3", "3", 1}} {
		insertPacked(t, store, s.id, "executor", "d-scratch", "D:/kairo", sha)
		if _, err := store.testExec(`UPDATE data_objects SET kind='run-snapshot',source_id=$2,project_scope_id=$3,files=$4,lifecycle='durable',present_listed=true,source_state='evicted' WHERE id=$1`,
			s.id, train.RunID+"~"+s.seq, projectID, s.files); err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
			VALUES($1,'e-durable','executor','E:/kairo','202611','verified',$2,$2,$2)`, s.id, now()); err != nil {
			t.Fatal(err)
		}
	}
	need, err := data.FetchNeedTx(ctx, store.db, "obj_s3")
	if err != nil {
		t.Fatal(err)
	}
	var head int64
	if err := store.db.QueryRowContext(ctx, `SELECT COALESCE(NULLIF(content_bytes,0),pack_bytes,0) FROM data_objects WHERE id='obj_s3'`).Scan(&head); err != nil || head >= need {
		t.Fatalf("head %d of a chain needing %d %v", head, need, err)
	}
	observe := func(storeID, root string, room int64) {
		t.Helper()
		free, total := data.MinFetchHeadroom+room, 2*data.MinFetchHeadroom+room
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: storeID, ExecutorID: "executor", Root: root, Usable: true, FreeBytes: &free, TotalBytes: &total}); err != nil {
			t.Fatal(err)
		}
	}
	observe("d-scratch", "D:/kairo", (head+need)/2)
	observe("f-scratch", "F:/kairo", 100*need)
	old := time.Now().Add(-2 * data.FetchMoveAfter).UTC().Format(time.RFC3339Nano)
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES('obj_s3','d-scratch','executor','D:/kairo','D:/kairo/inputs/obj_s3','fetching',$1,$1)`, old); err != nil {
		t.Fatal(err)
	}
	if before != nil {
		before(store, train.Execution.ID, need)
	}
	if _, err := store.testExec(`UPDATE object_placements SET refused_at=$1 WHERE object_id='obj_s3'`, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FetchesToMake(ctx, "executor"); err != nil {
		t.Fatal(err)
	}
	var storeID string
	if err := store.db.QueryRowContext(ctx, `SELECT store_id FROM object_placements WHERE object_id='obj_s3'`).Scan(&storeID); err != nil {
		t.Fatal(err)
	}
	return need, head, storeID
}
