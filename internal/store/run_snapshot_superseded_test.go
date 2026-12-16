package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"kairo/internal/id"
	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestARegenerableRunGetsNoPeriodicSnapshotAndOneLeftPackingIsAbandonedOnceItsOutputIsOrdered(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/")
	ctx := context.Background()
	declareTestStore(t, store,
		machine.Store{ID: "f-volatile", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "/var/kairo", Filesystem: "/"},
	)
	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "kinf"
[[tasks]]
name = "fetch"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["fetch-weights"]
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
	fetch := authorizeNext(t, store)
	out := data.RunOutput{AttemptID: fetch.Attempt.ID, LeaseID: fetch.Lease.ID, Epoch: fetch.Lease.CoordinationEpoch, RunID: fetch.RunID,
		StoreID: "f-volatile", ExecutorID: "executor", Root: "/var/kairo", Path: "/var/kairo/outputs/" + fetch.RunID}
	if err := store.RecordRunOutput(ctx, out); err != nil {
		t.Fatal(err)
	}
	epoch := fetch.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, fetch.Attempt.ID, fetch.Lease.ID, epoch, fetch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	store.SetDataPolicy(data.DataPolicy{RunSnapshotInterval: time.Hour})
	old := time.Now().Add(-3 * time.Hour).UTC().Format(time.RFC3339Nano)
	if _, err := store.testExec(`UPDATE run_outputs SET created_at=$1 WHERE run_id=$2`, old, fetch.RunID); err != nil {
		t.Fatal(err)
	}
	orders := func() map[string]data.PackOrder {
		t.Helper()
		got, err := store.PacksToMake(ctx, "executor")
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]data.PackOrder{}
		for _, o := range got {
			out[o.SourceID] = o
		}
		return out
	}
	if got := orders(); len(got) != 0 {
		t.Fatalf("a regenerable run was snapshotted: %+v", got)
	}
	snapshot := func(n string, checkpoint any) string {
		t.Helper()
		objectID := id.New("obj")
		if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,name,created_at,updated_at,checkpoint_command_id)
			VALUES($1,'run-snapshot',$2,'f-volatile','executor','/var/kairo',$3,$4,'packing','durable',$5,$6,$6,$7)`,
			objectID, fetch.RunID+"~"+n, out.Path, fetch.Execution.ProjectScopeID, "run-snapshots/"+fetch.RunID+"~"+n, old, checkpoint); err != nil {
			t.Fatal(err)
		}
		return objectID
	}
	commandID := id.New("cmd")
	if _, err := store.testExec(`INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at)
		VALUES($1,$2,$3,$4,$5,'checkpoint','operator_checkpoint','test','checkpointed',$6,$6)`,
		commandID, fetch.Execution.ID, fetch.Attempt.ID, fetch.Lease.ID, epoch, old); err != nil {
		t.Fatal(err)
	}
	periodic, checkpointed := snapshot("1", nil), snapshot("2", commandID)
	got := orders()
	if o := got[fetch.RunID+"~1"]; o.ObjectID != periodic || o.Superseded {
		t.Fatalf("a running run's snapshot %+v", o)
	}
	if err := store.AbandonPack(ctx, "executor", periodic, "test"); !errors.Is(err, data.ErrNotAbandonable) {
		t.Fatalf("a running run's snapshot abandoned: %v", err)
	}
	if err := store.RecordTerminal(ctx, fetch.Attempt.ID, fetch.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err := store.FinalizeQuiescence(ctx, fetch.Attempt.ID, fetch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	got = orders()
	if o := got[fetch.RunID]; !o.Identity || o.Superseded {
		t.Fatalf("the run's output %+v", o)
	}
	if o := got[fetch.RunID+"~1"]; o.ObjectID != periodic || !o.Superseded {
		t.Fatalf("the periodic snapshot once the output is ordered %+v", o)
	}
	if o := got[fetch.RunID+"~2"]; o.ObjectID != checkpointed || o.Superseded {
		t.Fatalf("the checkpoint's snapshot once the output is ordered %+v", o)
	}
	if err := store.AbandonPack(ctx, "other-executor", periodic, "test"); !errors.Is(err, data.ErrNotAbandonable) {
		t.Fatalf("abandoned by an executor not packing it: %v", err)
	}
	if err := store.AbandonPack(ctx, "executor", checkpointed, "test"); !errors.Is(err, data.ErrNotAbandonable) {
		t.Fatalf("a checkpoint's snapshot abandoned: %v", err)
	}
	if err := store.RecordPackProblem(ctx, "executor", periodic, "run snapshot not packed: 94455828480 bytes free"); err != nil {
		t.Fatal(err)
	}
	if err := store.AbandonPack(ctx, "executor", periodic, "its run's output is packed in its place"); err != nil {
		t.Fatal(err)
	}
	var state, source, reason string
	var problem sql.NullString
	if err := store.db.QueryRow(`SELECT state,source_state,source_reason,pack_problem FROM data_objects WHERE id=$1`, periodic).Scan(&state, &source, &reason, &problem); err != nil {
		t.Fatal(err)
	}
	if state != "abandoned" || source != data.SourceKept || reason != "superseded: its run's output is packed in its place" || problem.Valid {
		t.Fatalf("abandoned snapshot: %s %s %q, problem %v", state, source, reason, problem)
	}
	if _, still := orders()[fetch.RunID+"~1"]; still {
		t.Fatal("an abandoned snapshot is still ordered")
	}
	sha := strings.Repeat("ab", 32)
	if err := store.RecordPack(ctx, data.PackMade{ObjectID: periodic, ExecutorID: "executor", PackPath: "/var/kairo/packs/" + periodic + ".tar.zst",
		ManifestPath: "/var/kairo/packs/" + periodic + ".tar.zst.files.tsv", PackBytes: 100, ContentBytes: 50, Files: 1, PackSHA256: sha, ManifestSHA256: sha}); !errors.Is(err, data.ErrPackAbandoned) {
		t.Fatalf("a late pack of a superseded snapshot recorded: %v", err)
	}
	if err := store.db.QueryRow(`SELECT state FROM data_objects WHERE id=$1`, periodic).Scan(&state); err != nil || state != "abandoned" {
		t.Fatalf("a superseded snapshot after a late pack: %s %v", state, err)
	}
	var outputSource string
	if err := store.db.QueryRow(`SELECT source_state FROM data_objects WHERE kind='output' AND source_id=$1`, fetch.RunID).Scan(&outputSource); err != nil || outputSource != data.SourcePresent {
		t.Fatalf("the output's source after its snapshot was abandoned: %q %v", outputSource, err)
	}
	later := snapshot("3", nil)
	if err := store.AbandonPack(ctx, "executor", got[fetch.RunID].ObjectID, "its directory is gone"); err != nil {
		t.Fatal(err)
	}
	if o := orders()[fetch.RunID+"~3"]; o.ObjectID != later || o.Superseded {
		t.Fatalf("a snapshot superseded by an output abandoned for its gone directory: %+v", o)
	}
}
