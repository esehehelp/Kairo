package store

import (
	"context"
	"testing"

	"kairo/internal/store/data"
)

func TestTheLocalPackOfADroppedDefaultImportGoesWithoutACopyAsDeclared(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,pack_path,project_scope_id,state,name,lifecycle,source_state,manifest,created_at,updated_at)
		SELECT 'obj_own','import','obj_own','d-scratch','win-exec','D:/kairo','D:/data/own','D:/kairo/packs/obj_own.tar.zst',id,'packed','own','durable','present','path\tbytes\tsha256\tmtime_ns\n',$1,$1
		FROM coordination_scopes WHERE kind='project' AND external_key='imp'`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at) VALUES('obj_own','gone-durable','win-exec','G:/kairo','202612','verified',$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	ordered := func() []data.DeletionOrder {
		t.Helper()
		orders, err := store.DeletionsToMake(ctx, "win-exec")
		if err != nil {
			t.Fatal(err)
		}
		return orders
	}
	if orders := ordered(); len(orders) != 0 {
		t.Fatalf("a pack deleted with its only copy on a store no longer declared, not dropped: %+v", orders)
	}
	got, err := store.DropData(ctx, data.DropRequest{Project: "imp", Objects: []string{"obj_own"}, Confirm: true}, "tester")
	if err != nil || len(got) != 1 || !got[0].Dropped {
		t.Fatalf("drop %+v %v", got, err)
	}
	orders := ordered()
	if len(orders) != 1 || orders[0].ObjectID != "obj_own" || orders[0].DeleteSource {
		t.Fatalf("orders once dropped %+v: only its pack goes, its directory is its owner's", orders)
	}
	if err := store.SettleDeletion(ctx, data.ObjectDeletion{ObjectID: "obj_own", ExecutorID: "win-exec", State: data.SourceKept, Reason: "imported without delete_source: left where it is"}); err != nil {
		t.Fatal(err)
	}
	var source string
	if err := store.db.QueryRow(`SELECT source_state FROM data_objects WHERE id='obj_own'`).Scan(&source); err != nil || source != data.SourceKept {
		t.Fatalf("source %s %v", source, err)
	}
	if orders := ordered(); len(orders) != 0 {
		t.Fatalf("ordered again: %+v", orders)
	}
}

func TestADroppedDefaultImportWithNoCopyAtAllHasItsPackGoAndOneWithDeleteSourceDoesNot(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	for id, deleteSource := range map[string]bool{"obj_own": false, "obj_managed": true} {
		if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,pack_path,project_scope_id,state,name,lifecycle,source_state,manifest,delete_source,created_at,updated_at)
			SELECT $1,'import',$1,'d-scratch','win-exec','D:/kairo','D:/data/'||$1,'D:/kairo/packs/'||$1||'.tar.zst',id,'packed',$1,'durable','present','path\tbytes\tsha256\tmtime_ns\n',$2,$3,$3
			FROM coordination_scopes WHERE kind='project' AND external_key='imp'`, id, deleteSource, now()); err != nil {
			t.Fatal(err)
		}
	}
	got, err := store.DropData(ctx, data.DropRequest{Project: "imp", Objects: []string{"obj_own", "obj_managed"}, Confirm: true}, "tester")
	if err != nil || len(got) != 2 || !got[0].Dropped || !got[1].Dropped {
		t.Fatalf("drop %+v %v", got, err)
	}
	ordered := func() []data.DeletionOrder {
		t.Helper()
		orders, err := store.DeletionsToMake(ctx, "win-exec")
		if err != nil {
			t.Fatal(err)
		}
		return orders
	}
	orders := ordered()
	if len(orders) != 1 || orders[0].ObjectID != "obj_own" || orders[0].DeleteSource {
		t.Fatalf("orders %+v: only the default import's pack goes, with no copy anywhere; one imported with --delete-source waits for a good copy", orders)
	}
	if err := store.SettleDeletion(ctx, data.ObjectDeletion{ObjectID: "obj_own", ExecutorID: "win-exec", State: data.SourceKept, Reason: "imported without delete_source: left where it is"}); err != nil {
		t.Fatal(err)
	}
	if orders := ordered(); len(orders) != 0 {
		t.Fatalf("ordered again once settled: %+v", orders)
	}
}
