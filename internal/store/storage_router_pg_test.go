package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
)

func TestDropOutlivedSnapshotsReclaimsTemporalRunAndOptionalSucceededWall(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	addTestDisk(t, store, "node", "E:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "win-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"wsl2"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store, machine.Store{ID: "d-vol", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"})
	declareTestStore(t, store, machine.Store{ID: "e-dur", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo-dur", Filesystem: "E:"})

	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "ml"
[[tasks]]
name = "prep"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["prep"]
cwd = "/work"
regenerable = true
[[tasks]]
name = "train"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["train"]
cwd = "/work"
`)); err != nil {
		t.Fatal(err)
	}

	var projectID, prepTaskID, trainTaskID string
	if err := store.db.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key='ml'`).Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name='prep'`, projectID).Scan(&prepTaskID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name='train'`, projectID).Scan(&trainTaskID); err != nil {
		t.Fatal(err)
	}

	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	var prepExeID, trainExeID string
	if err := store.db.QueryRowContext(ctx, `SELECT execution_id FROM orchestration_task_executions WHERE task_scope_id=$1`, prepTaskID).Scan(&prepExeID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT execution_id FROM orchestration_task_executions WHERE task_scope_id=$1`, trainTaskID).Scan(&trainExeID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET state='succeeded',updated_at=$1 WHERE task_scope_id IN($2,$3)`, now, prepTaskID, trainTaskID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE execution_requests SET state='terminal',terminal_at=$1 WHERE id IN($2,$3)`, now, prepExeID, trainExeID); err != nil {
		t.Fatal(err)
	}

	sha := strings.Repeat("a", 64)
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,source_state,content_bytes,pack_bytes,pack_sha256,manifest_sha256,producer_task_scope_id,created_at,updated_at)
		VALUES
		('obj_prep_out','output',$5,'d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_prep',$1,'packed','temporal','present',200000000,0,NULL,$2,$3,$4,$4),
		('obj_prep_snap','run-snapshot',$6,'d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_prep',$1,'packed','durable','deleted',200000000,150000000,$2,$2,NULL,$4,$4),
		('obj_train_out','output',$7,'d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_train',$1,'packed','durable','deleted',200000000,180000000,$2,$2,NULL,$4,$4),
		('obj_train_snap','run-snapshot',$8,'d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_train',$1,'packed','durable','deleted',200000000,140000000,$2,$2,NULL,$4,$4)`,
		projectID, sha, prepTaskID, now, prepExeID, prepExeID+"~1", trainExeID, trainExeID+"~1"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET checkpoint_command_id='cmd_wall_1' WHERE id='obj_train_snap'`); err != nil {
		t.Fatal(err)
	}
	for _, oid := range []string{"obj_prep_snap", "obj_train_out", "obj_train_snap"} {
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,verified_at,created_at,updated_at)
			VALUES($1,'e-dur','win-exec','E:/kairo-dur','202612','verified',$2,$2,$2)`, oid, now); err != nil {
			t.Fatal(err)
		}
	}

	routesBefore, err := store.DataRoutes(ctx, DataRoutesFilter{Project: "ml"})
	if err != nil {
		t.Fatalf("DataRoutes: %v", err)
	}
	byID := map[string]DataRouteEntry{}
	for _, o := range routesBefore.Objects {
		byID[o.ObjectID] = o
	}
	if byID["obj_prep_out"].Lane != LaneComputeBacked {
		t.Fatalf("expected obj_prep_out compute-backed, got %+v", byID["obj_prep_out"])
	}
	if !byID["obj_prep_snap"].Reclaimable || byID["obj_prep_snap"].Lane != LaneCheckpointChain {
		t.Fatalf("expected obj_prep_snap reclaimable in checkpoint-chain, got %+v", byID["obj_prep_snap"])
	}
	if byID["obj_train_snap"].Reclaimable {
		t.Fatalf("expected obj_train_snap held by wall when ReleaseCheckpointWallsOnOutput=false, got %+v", byID["obj_train_snap"])
	}
	if byID["obj_train_out"].Lane != LaneDurableRetained || byID["obj_train_out"].StorageFormat != "cas-blob" {
		t.Fatalf("expected obj_train_out durable-retained cas-blob, got %+v", byID["obj_train_out"])
	}

	if _, err := store.CopiesToMake(ctx, "win-exec"); err != nil {
		t.Fatalf("CopiesToMake (releaseWalls=false): %v", err)
	}
	var prepDropped, trainDropped bool
	if err := store.db.QueryRowContext(ctx, `SELECT dropped_at IS NOT NULL FROM data_objects WHERE id='obj_prep_snap'`).Scan(&prepDropped); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT dropped_at IS NOT NULL FROM data_objects WHERE id='obj_train_snap'`).Scan(&trainDropped); err != nil {
		t.Fatal(err)
	}
	if !prepDropped {
		t.Fatal("expected temporal run's leftover durable snapshot to be dropped automatically")
	}
	if trainDropped {
		t.Fatal("expected succeeded run's wall-held snapshot to stay kept when ReleaseCheckpointWallsOnOutput=false")
	}

	store.SetDataPolicy(DataPolicy{ReleaseCheckpointWallsOnOutput: true})
	if _, err := store.CopiesToMake(ctx, "win-exec"); err != nil {
		t.Fatalf("CopiesToMake (releaseWalls=true): %v", err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT dropped_at IS NOT NULL FROM data_objects WHERE id='obj_train_snap'`).Scan(&trainDropped); err != nil {
		t.Fatal(err)
	}
	if !trainDropped {
		t.Fatal("expected succeeded run's wall-held snapshot to be dropped when ReleaseCheckpointWallsOnOutput=true")
	}
}
