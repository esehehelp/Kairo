package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestAKeptSourceIsDeletedOnceReleased(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{"pack_addr":"192.0.2.10:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "old-exec", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{}`), Enabled: false}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertNode(ctx, Node{ID: "gone", Name: "gone", OS: "linux", Architecture: "amd64", Enabled: false}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "gone-exec", NodeID: "gone", Kind: "linux", Attributes: json.RawMessage(`{}`), Enabled: false}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "executor", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "D:/kairo", Filesystem: "D:"},
	)
	sha := strings.Repeat("ab", 32)
	kept := func(id, executorID, storeID, root, kind string, copied bool) {
		t.Helper()
		insertPacked(t, store, id, executorID, storeID, root, sha)
		if _, err := store.testExec(`UPDATE data_objects SET kind=$2,source_path=$3,source_state='kept',source_reason='not deleted: the source holds what its pack does not: tmp/.s.PGSQL.55432 is a special file (not packed)' WHERE id=$1`,
			id, kind, root+"/outputs/"+id); err != nil {
			t.Fatal(err)
		}
		if copied {
			if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
				VALUES($1,'e-durable','executor','E:/kairo','202611','verified',$2,$2,$2)`, id, now()); err != nil {
				t.Fatal(err)
			}
		}
	}
	kept("obj_here", "executor", "d-scratch", "D:/kairo", data.ObjectOutput, true)
	kept("obj_handed", "old-exec", "d-scratch", "D:/kairo", data.ObjectOutput, true)
	kept("obj_gone", "gone-exec", "gone-scratch", "/srv/kairo", data.ObjectOutput, true)
	kept("obj_nocopy", "executor", "d-scratch", "D:/kairo", data.ObjectOutput, false)
	kept("obj_import", "executor", "d-scratch", "D:/kairo", data.ObjectImport, true)
	kept("obj_impdel", "executor", "d-scratch", "D:/kairo", data.ObjectImport, true)
	if _, err := store.testExec(`UPDATE data_objects SET delete_source=true,source_path='D:/elsewhere/ckpt',source_reason='not deleted: the source holds what its pack does not: D:/elsewhere/ckpt, not on the filesystem of the store it was packed on' WHERE id='obj_impdel'`); err != nil {
		t.Fatal(err)
	}
	importsKept := func() *ControlAlert {
		t.Helper()
		alerts, err := store.ControlAlerts(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range alerts {
			if a.Kind == AlertImportsKept {
				return &a
			}
		}
		return nil
	}
	if a := importsKept(); a == nil || a.NodeID != "node" || !strings.Contains(a.Message, "1 directory imported with --delete-source") || !strings.Contains(a.Message, "D:/elsewhere/ckpt") {
		t.Fatalf("kept imports not warned of: %+v", a)
	}

	release := func(confirm bool, objects ...string) map[string]data.ReleasedSource {
		t.Helper()
		out, err := store.ReleaseSources(ctx, data.ReleaseRequest{Objects: objects, All: len(objects) == 0, Confirm: confirm}, "operator-test")
		if err != nil {
			t.Fatal(err)
		}
		by := map[string]data.ReleasedSource{}
		for _, r := range out {
			by[r.ObjectID] = r
		}
		return by
	}
	sourceState := func(id string) (state, reason, executor string) {
		t.Helper()
		if err := store.db.QueryRowContext(ctx, `SELECT source_state,COALESCE(source_reason,''),executor_id FROM data_objects WHERE id=$1`, id).Scan(&state, &reason, &executor); err != nil {
			t.Fatal(err)
		}
		return state, reason, executor
	}
	got := release(false)
	if len(got) != 5 || !got["obj_here"].Released || !got["obj_handed"].Released || !got["obj_gone"].Gone || got["obj_nocopy"].Refused == "" || !got["obj_impdel"].Released {
		t.Fatalf("dry run %+v", got)
	}
	if s, _, _ := sourceState("obj_here"); s != data.SourceKept {
		t.Fatalf("a dry run changed obj_here to %s", s)
	}
	if got = release(false, "obj_import"); got["obj_import"].Refused == "" {
		t.Fatalf("an import's directory released: %+v", got)
	}
	if _, err := store.ReleaseSources(ctx, data.ReleaseRequest{Objects: []string{"obj_none"}}, "operator-test"); !errors.Is(err, data.ErrReleaseRefused) {
		t.Fatalf("an unknown object: %v", err)
	}

	got = release(true)
	if s, reason, _ := sourceState("obj_here"); s != data.SourcePresent || !strings.HasPrefix(reason, data.ReleasedPrefix+"operator-test") {
		t.Fatalf("obj_here released: %s %q", s, reason)
	}
	if s, _, executor := sourceState("obj_handed"); s != data.SourcePresent || executor != "executor" {
		t.Fatalf("obj_handed released: %s, executor %s (want the store's executor now)", s, executor)
	}
	if s, reason, _ := sourceState("obj_gone"); s != data.SourceDeleted || !strings.Contains(reason, "retired") {
		t.Fatalf("obj_gone: %s %q", s, reason)
	}
	if s, _, _ := sourceState("obj_nocopy"); s != data.SourceKept {
		t.Fatalf("obj_nocopy, without a copy: %s", s)
	}
	orders, err := store.DeletionsToMake(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	released := map[string]bool{}
	for _, o := range orders {
		released[o.ObjectID] = o.Released
	}
	if len(orders) != 3 || !released["obj_here"] || !released["obj_handed"] || !released["obj_impdel"] {
		t.Fatalf("deletion orders %+v, want obj_here, obj_handed and obj_impdel released", orders)
	}
	if a := importsKept(); a != nil {
		t.Fatalf("a released import still warned of: %+v", a)
	}
	if err := store.SettleDeletion(ctx, data.ObjectDeletion{ObjectID: "obj_here", ExecutorID: "executor", State: data.SourceDeleting}); err != nil {
		t.Fatal(err)
	}
	if orders, err = store.DeletionsToMake(ctx, "executor"); err != nil || len(orders) != 3 || !orders[0].Released || !orders[1].Released || !orders[2].Released {
		t.Fatalf("orders once claimed %+v %v", orders, err)
	}
	if err := store.SettleDeletion(ctx, data.ObjectDeletion{ObjectID: "obj_here", ExecutorID: "executor", State: data.SourceDeleted}); err != nil {
		t.Fatal(err)
	}
	if s, _, _ := sourceState("obj_here"); s != data.SourceDeleted {
		t.Fatalf("obj_here once deleted: %s", s)
	}
	reader, _, err := store.SubmitExecution(ctx, ExecutionSpec{ClientRequestID: "reader", Scope: ScopePath{Project: "rel", Queue: "q", Task: "reader"},
		Argv: []string{"read"}, CWD: "/w", ExecutorSelector: json.RawMessage(`{"labels":{}}`), Inputs: []datainput.Input{{Name: "in", Object: "obj_handed"}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET project_scope_id=$1 WHERE id='obj_handed'`, reader.ProjectScopeID); err != nil {
		t.Fatal(err)
	}
	if err := store.SettleDeletion(ctx, data.ObjectDeletion{ObjectID: "obj_handed", ExecutorID: "executor", State: data.SourceDeleting}); !errors.Is(err, ErrStaleEpoch) || !strings.Contains(err.Error(), "read in place") {
		t.Fatalf("a source read in place claimed: %v", err)
	}
}

func TestAMissingScratchOnARetiredNodeIsReleased(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "E:")
	ctx := context.Background()
	if err := store.UpsertNode(ctx, Node{ID: "gone", Name: "gone", OS: "linux", Architecture: "amd64", Enabled: false}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "gone-exec", NodeID: "gone", Kind: "linux", Attributes: json.RawMessage(`{}`), Enabled: false}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store, machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "executor", Root: "E:/kairo", Filesystem: "E:"})
	execution, _, err := store.SubmitExecution(ctx, ExecutionSpec{ClientRequestID: "scratch", Scope: ScopePath{Project: "rel", Queue: "q", Task: "t"},
		Argv: []string{"run"}, CWD: "/w", ExecutorSelector: json.RawMessage(`{"labels":{}}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO attempts(id,execution_id,state,executor_id,coordination_epoch) VALUES('att-gone',$1,'exited','gone-exec',1)`, execution.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO attempt_scratch(attempt_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at,missing_at)
		VALUES('att-gone','gone-scratch','gone-exec','/srv/kairo','/srv/kairo/scratch/att-gone','missing',0,$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	insertPacked(t, store, "obj_scratch", "gone-exec", "gone-scratch", "/srv/kairo", strings.Repeat("cd", 32))
	if _, err := store.testExec(`UPDATE data_objects SET kind=$1,source_id='att-gone',source_path='/srv/kairo/scratch/att-gone',source_state='kept',source_reason='not deleted: a special file' WHERE id='obj_scratch'`, data.ObjectScratch); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
		VALUES('obj_scratch','e-durable','executor','E:/kairo','202611','verified',$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	out, err := store.ReleaseSources(ctx, data.ReleaseRequest{Objects: []string{"obj_scratch"}, Confirm: true}, "operator-test")
	if err != nil || len(out) != 1 || !out[0].Gone {
		t.Fatalf("released %+v %v", out, err)
	}
	var source, scratch string
	if err := store.db.QueryRowContext(ctx, `SELECT d.source_state,s.state FROM data_objects d JOIN attempt_scratch s ON s.attempt_id=d.source_id WHERE d.id='obj_scratch'`).Scan(&source, &scratch); err != nil {
		t.Fatal(err)
	}
	if source != data.SourceDeleted || scratch != "deleted" {
		t.Fatalf("source %s, scratch %s", source, scratch)
	}
}

func TestAnImportIsNotReleasedOnceItsDirectoryWasImportedAgain(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{"pack_addr":"192.0.2.10:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "executor", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "D:/kairo", Filesystem: "D:"},
	)
	sha := strings.Repeat("ab", 32)
	imported := func(id, dir, created string, deleteSource bool) {
		t.Helper()
		insertPacked(t, store, id, "executor", "d-scratch", "D:/kairo", sha)
		if _, err := store.testExec(`UPDATE data_objects SET kind='import',source_path=$2,delete_source=$3,created_at=$4,source_state='kept',
			source_reason='not deleted: the source has changed since it was packed' WHERE id=$1`, id, dir, deleteSource, created); err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
			VALUES($1,'e-durable','executor','E:/kairo','202611','verified',$2,$2,$2)`, id, now()); err != nil {
			t.Fatal(err)
		}
	}
	imported("obj_old", "D:/data/ds", "2026-11-06T01:02:03Z", true)
	imported("obj_again", "D:/data/ds", "2026-11-07T01:02:03Z", false)
	imported("obj_inner", "D:/data/set/part", "2026-11-06T01:02:03Z", true)
	imported("obj_outer", "D:/data/set", "2026-11-08T01:02:03Z", false)
	imported("obj_alone", "D:/data/alone", "2026-11-06T01:02:03Z", true)
	imported("obj_later", "D:/data/later", "2026-11-09T01:02:03Z", true)
	imported("obj_before", "D:/data/later", "2026-11-05T01:02:03Z", false)
	release := func(confirm bool, objects ...string) map[string]data.ReleasedSource {
		t.Helper()
		out, err := store.ReleaseSources(ctx, data.ReleaseRequest{Objects: objects, All: len(objects) == 0, Confirm: confirm}, "operator-test")
		if err != nil {
			t.Fatal(err)
		}
		by := map[string]data.ReleasedSource{}
		for _, r := range out {
			by[r.ObjectID] = r
		}
		return by
	}
	if got := release(false, "obj_old"); got["obj_old"].Released || !strings.Contains(got["obj_old"].Refused, "obj_again") {
		t.Fatalf("an import whose directory was imported again released: %+v", got)
	}
	got := release(true)
	if got["obj_old"].Released || got["obj_inner"].Released || !strings.Contains(got["obj_inner"].Refused, "obj_outer") || !got["obj_alone"].Released || !got["obj_later"].Released {
		t.Fatalf("released %+v", got)
	}
	orders, err := store.DeletionsToMake(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ordered := map[string]bool{}
	for _, o := range orders {
		ordered[o.ObjectID] = true
	}
	if len(orders) != 2 || !ordered["obj_alone"] || !ordered["obj_later"] {
		t.Fatalf("deletion orders %+v, want obj_alone and obj_later only", orders)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted' WHERE id='obj_again'`); err != nil {
		t.Fatal(err)
	}
	if got := release(false, "obj_old"); !got["obj_old"].Released {
		t.Fatalf("an import whose later import is gone not released: %+v", got)
	}
}
