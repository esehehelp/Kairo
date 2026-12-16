package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestDroppedDataKeepsOnlyItsFileList(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "durable-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "c-durable", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "C:/_kairo-durable", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "durable-exec", Root: "D:/kairo", Filesystem: "D:"},
	)
	if _, err := store.testExec(`INSERT INTO coordination_scopes(id,kind,external_key,created_at,updated_at) VALUES('scp_corpus','project','corpus','2026-11-06T01:02:03Z','2026-11-06T01:02:03Z')`); err != nil {
		t.Fatal(err)
	}
	list := "data/part-0.bin\t10\t" + strings.Repeat("ab", 32) + "\t2026-11-06T01:02:03Z\n"
	sum := sha256.Sum256([]byte(list))
	listSHA := hex.EncodeToString(sum[:])
	sha := strings.Repeat("cd", 32)
	for _, id := range []string{"obj_mix", "obj_scratch"} {
		insertPacked(t, store, id, "executor", "d-scratch", "D:/kairo", sha)
		if _, err := store.testExec(`UPDATE data_objects SET project_scope_id='scp_corpus',name=$1,kind=$2,manifest_sha256=$3 WHERE id=$4`,
			"datasets/"+id, map[string]string{"obj_mix": data.ObjectImport, "obj_scratch": data.ObjectScratch}[id], listSHA, id); err != nil {
			t.Fatal(err)
		}
		for _, s := range []struct{ id, root string }{{"c-durable", "C:/_kairo-durable"}, {"e-durable", "E:/kairo"}} {
			if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
				VALUES($1,$2,'durable-exec',$3,'202611','verified','2026-11-06T01:02:03Z','2026-11-06T01:02:03Z','2026-11-06T01:02:03Z')`, id, s.id, s.root); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at,ready_at)
		VALUES('obj_mix','d-scratch','durable-exec','D:/kairo','D:/kairo/inputs/obj_mix','ready',50,'2026-11-06T01:02:03Z','2026-11-06T01:02:03Z','2026-11-06T01:02:03Z')`); err != nil {
		t.Fatal(err)
	}
	lifecycle := func() (string, bool) {
		t.Helper()
		var l string
		var dropped bool
		if err := store.db.QueryRowContext(ctx, `SELECT lifecycle,dropped_at IS NOT NULL FROM data_objects WHERE id='obj_mix'`).Scan(&l, &dropped); err != nil {
			t.Fatal(err)
		}
		return l, dropped
	}

	if _, err := store.DropData(ctx, data.DropRequest{Project: "corpus", Objects: []string{"obj_none"}}, "tester"); !errors.Is(err, data.ErrDropRefused) {
		t.Fatalf("an object not there: %v", err)
	}
	got, err := store.DropData(ctx, data.DropRequest{Project: "corpus", NamePrefix: "datasets/"}, "tester")
	if err != nil || len(got) != 2 {
		t.Fatalf("dry run %+v %v", got, err)
	}
	if got[0].ObjectID != "obj_mix" || got[0].Refused != "" || got[0].Dropped || got[0].Copies != 2 || got[0].Placements != 1 || got[1].Refused == "" {
		t.Fatalf("dry run %+v", got)
	}
	if l, dropped := lifecycle(); l != data.LifecycleDurable || dropped {
		t.Fatalf("a dry run changed the object: %s %v", l, dropped)
	}
	got, err = store.DropData(ctx, data.DropRequest{Project: "corpus", NamePrefix: "datasets/", Reason: "a mix: made again from raw", Confirm: true}, "tester")
	if err != nil || !got[0].Dropped || got[1].Dropped {
		t.Fatalf("drop %+v %v", got, err)
	}
	if l, dropped := lifecycle(); l != data.LifecycleTemporal || !dropped {
		t.Fatalf("dropped object %s %v", l, dropped)
	}

	orders, err := store.CopiesToMake(ctx, "durable-exec")
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range orders {
		if o.Drop {
			t.Fatalf("a copy removed while the object's pack is on its node still: %+v", o)
		}
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted' WHERE id='obj_mix'`); err != nil {
		t.Fatal(err)
	}
	if orders, err = store.CopiesToMake(ctx, "durable-exec"); err != nil {
		t.Fatal(err)
	}
	var drops []data.CopyOrder
	for _, o := range orders {
		if o.Drop {
			drops = append(drops, o)
		} else if !o.DescribeOnly {
			t.Fatalf("an order other than a drop: %+v", o)
		}
	}
	if len(drops) != 2 || !drops[0].Shed || !drops[0].SendList || drops[0].ObjectID != "obj_mix" {
		t.Fatalf("drop orders %+v", drops)
	}
	if err := store.ClaimShed(ctx, "durable-exec", "obj_mix", "c-durable"); !errors.Is(err, data.ErrShedRefused) {
		t.Fatalf("a copy removed before the list is kept: %v", err)
	}
	if err := store.KeepIdentity(ctx, "durable-exec", "obj_mix", "c-durable", list+"extra\n"); !errors.Is(err, data.ErrIdentityRefused) {
		t.Fatalf("another list kept: %v", err)
	}
	if err := store.KeepIdentity(ctx, "durable-exec", "obj_scratch", "c-durable", list); !errors.Is(err, data.ErrIdentityRefused) {
		t.Fatalf("the list of an object not dropped kept: %v", err)
	}
	if err := store.KeepIdentity(ctx, "durable-exec", "obj_mix", "c-durable", list); err != nil {
		t.Fatal(err)
	}
	var kept string
	if err := store.db.QueryRowContext(ctx, `SELECT manifest FROM data_objects WHERE id='obj_mix'`).Scan(&kept); err != nil || kept != list {
		t.Fatalf("identity %q %v", kept, err)
	}
	if orders, err = store.CopiesToMake(ctx, "durable-exec"); err != nil {
		t.Fatal(err)
	}
	for _, o := range orders {
		if o.Drop && o.SendList {
			t.Fatalf("the list asked for again: %+v", o)
		}
	}
	for _, s := range []string{"c-durable", "e-durable"} {
		if err := store.ClaimShed(ctx, "durable-exec", "obj_mix", s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if orders, err = store.CopiesToMake(ctx, "durable-exec"); err != nil {
		t.Fatal(err)
	}
	for _, o := range orders {
		if o.ObjectID == "obj_mix" {
			t.Fatalf("an order for the dropped object once its copies are gone: %+v", o)
		}
	}

	evictions, err := store.EvictionsToMake(ctx, "durable-exec", nil)
	if err != nil || len(evictions) != 1 || evictions[0].ObjectID != "obj_mix" || evictions[0].Kind != data.EvictPlacement {
		t.Fatalf("evictions %+v %v", evictions, err)
	}
	if err := store.SettleEviction(ctx, data.EvictionSettled{ObjectID: "obj_mix", Kind: data.EvictPlacement, StoreID: "d-scratch", ExecutorID: "durable-exec", Evicted: true}); err != nil {
		t.Fatal(err)
	}

	why, hard, err := data.RegenerationWaitTx(ctx, store.db, "obj_mix", "node")
	if err != nil || !hard || !strings.Contains(why, "dropped data") {
		t.Fatalf("reader's wait %q %v %v", why, hard, err)
	}
	if got, err = store.DropData(ctx, data.DropRequest{Project: "corpus", Objects: []string{"obj_mix"}, Confirm: true}, "tester"); err != nil || len(got) != 1 || !got[0].Dropped {
		t.Fatalf("again %+v %v", got, err)
	}
}

func TestDataIsNotDroppedOnACopyOnAStoreNoLongerDeclared(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "durable-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "durable-exec", Root: "D:/kairo", Filesystem: "D:"},
	)
	if _, err := store.testExec(`INSERT INTO coordination_scopes(id,kind,external_key,created_at,updated_at) VALUES('scp_corpus','project','corpus','2026-11-06T01:02:03Z','2026-11-06T01:02:03Z')`); err != nil {
		t.Fatal(err)
	}
	insertPacked(t, store, "obj_lone", "executor", "d-scratch", "D:/kairo", strings.Repeat("cd", 32))
	if _, err := store.testExec(`UPDATE data_objects SET project_scope_id='scp_corpus',name='datasets/lone',kind='import' WHERE id='obj_lone'`); err != nil {
		t.Fatal(err)
	}
	copied := func(storeID, root string) {
		t.Helper()
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
			VALUES('obj_lone',$1,'durable-exec',$2,'202611','verified','2026-11-06T01:02:03Z','2026-11-06T01:02:03Z','2026-11-06T01:02:03Z')`, storeID, root); err != nil {
			t.Fatal(err)
		}
	}
	drop := func() data.DroppedObject {
		t.Helper()
		got, err := store.DropData(ctx, data.DropRequest{Project: "corpus", Objects: []string{"obj_lone"}}, "tester")
		if err != nil || len(got) != 1 {
			t.Fatalf("drop %+v %v", got, err)
		}
		return got[0]
	}
	copied("f-gone", "F:/kairo")
	if got := drop(); got.Refused == "" || !strings.Contains(got.Refused, "declared") {
		t.Fatalf("dropped on a copy on a store no longer declared: %+v", got)
	}
	copied("e-durable", "E:/kairo")
	if got := drop(); got.Refused != "" {
		t.Fatalf("not dropped on a copy as declared: %+v", got)
	}
}

func TestARunSnapshotIsDroppedOnlyOnceItsRunEndedAndNoCheckpointOrLaterSnapshotNeedsIt(t *testing.T) {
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
[tasks.execution.executor]
labels = { environment = "wsl2" }
`)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	fetch := authorizeNext(t, store)
	epoch := fetch.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, fetch.Attempt.ID, fetch.Lease.ID, epoch, fetch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	list := "w.bin\t4\t" + strings.Repeat("ab", 32) + "\t1\n"
	snapshot := func(n, id, created string) string {
		t.Helper()
		insertPacked(t, store, id, "executor", "f-volatile", "/var/kairo", strings.Repeat("cd", 32))
		if _, err := store.testExec(`UPDATE data_objects SET kind='run-snapshot',source_id=$1,name=$2,project_scope_id=$3,lifecycle='durable',source_state='kept',manifest=$4,created_at=$5 WHERE id=$6`,
			fetch.RunID+"~"+n, "run-snapshots/"+fetch.RunID+"~"+n, fetch.Execution.ProjectScopeID, list, created, id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	first, second, third := snapshot("1", "obj_snapc", "2026-11-06T01:02:03Z"), snapshot("2", "obj_snapa", "2026-11-06T01:02:01Z"), snapshot("3", "obj_snapb", "2026-11-06T01:02:02Z")
	commandID := "cmd_drop_ckpt"
	if _, err := store.testExec(`INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,created_at,updated_at)
		VALUES($1,$2,$3,$4,$5,'checkpoint','operator_checkpoint','test','checkpointed','2026-12-16T00:00:00Z','2026-12-16T00:00:00Z')`,
		commandID, fetch.Execution.ID, fetch.Attempt.ID, fetch.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET checkpoint_command_id=$1 WHERE id=$2`, commandID, third); err != nil {
		t.Fatal(err)
	}
	refused := func(objects ...string) map[string]string {
		t.Helper()
		got, err := store.DropData(ctx, data.DropRequest{Project: "kinf", Objects: objects}, "tester")
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, o := range got {
			out[o.ObjectID] = o.Refused
		}
		return out
	}
	if why := refused(first)[first]; !strings.Contains(why, "has not ended") {
		t.Fatalf("a snapshot of a running run: %q", why)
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
	later := func(n int) string {
		return fmt.Sprintf("%d later run snapshot(s) of run %s build on it", n, fetch.RunID)
	}
	why := refused(third, first, second)
	if why[first] != later(2) || why[second] != later(1) || !strings.Contains(why[third], "a rerun from that checkpoint starts from it") {
		t.Fatalf("refusals %q", why)
	}
	if _, err := store.testExec(`INSERT INTO checkpoint_removals(command_id,run_id,store_id,executor_id,path,state,created_at,updated_at)
		VALUES($1,$2,'f-volatile','executor','/var/kairo/outputs/x','removing','2026-12-16T00:00:00Z','2026-12-16T00:00:00Z')`, commandID, fetch.RunID); err != nil {
		t.Fatal(err)
	}
	if why := refused(second, third, first); !strings.Contains(why[third], "being removed") || why[second] != later(1) || why[first] != later(2) {
		t.Fatalf("a checkpoint being removed: %q", why)
	}
	if _, err := store.testExec(`UPDATE checkpoint_removals SET state='removed' WHERE command_id=$1`, commandID); err != nil {
		t.Fatal(err)
	}
	if why := refused(first); why[first] != later(2) {
		t.Fatalf("a snapshot alone, while ordinary later snapshots are packed: %q", why)
	}
	if why := refused(second, first); why[first] != later(2) || why[second] != later(1) {
		t.Fatalf("two snapshots, while the last is packed: %q", why)
	}
	if why := refused(second, third, first); why[first] != "" || why[second] != "" || why[third] != "" {
		t.Fatalf("a whole ended run whose checkpoint was removed, in one request: %q", why)
	}
	got, err := store.DropData(ctx, data.DropRequest{Project: "kinf", Objects: []string{third, first, second}, Reason: "a regenerable fetch's snapshots", Confirm: true}, "tester")
	if err != nil || len(got) != 3 || got[0].ObjectID != second || got[1].ObjectID != third || got[2].ObjectID != first || !got[0].Dropped || !got[1].Dropped || !got[2].Dropped {
		t.Fatalf("drop %+v %v", got, err)
	}
	for _, id := range []string{first, second, third} {
		var lifecycle string
		var dropped bool
		if err := store.db.QueryRowContext(ctx, `SELECT lifecycle,dropped_at IS NOT NULL FROM data_objects WHERE id=$1`, id).Scan(&lifecycle, &dropped); err != nil || lifecycle != data.LifecycleTemporal || !dropped {
			t.Fatalf("dropped snapshot %s: %s %v %v", id, lifecycle, dropped, err)
		}
	}
}
