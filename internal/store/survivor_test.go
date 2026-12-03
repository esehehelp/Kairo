package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestACopyOnAStoreThatWasUnusableKeepsNoOtherCopyUntilReadAgain(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "durable-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	stores := []machine.Store{
		{ID: "a-old", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "C:/_kairo-durable", Filesystem: "D:", Drain: true},
		{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "E:/kairo", Filesystem: "D:"},
		{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "durable-exec", Root: "D:/kairo", Filesystem: "D:"},
	}
	declareTestStore(t, store, stores...)
	sha := strings.Repeat("aa", 32)
	insertPacked(t, store, "obj_1", "executor", "d-scratch", "D:/kairo", sha)
	verified := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)
	for _, s := range []machine.Store{stores[0], stores[1]} {
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,path,manifest_path,created_at,updated_at,verified_at)
			VALUES('obj_1',$1,'durable-exec',$2,'202611','verified',$3,$4,$5,$5,$5)`,
			s.ID, s.Root, s.Root+"/objects/202611/obj_1.tar.zst", s.Root+"/objects/202611/obj_1.tar.zst.files.tsv", verified); err != nil {
			t.Fatal(err)
		}
	}
	observe := func(usable bool) {
		t.Helper()
		free, total := int64(1)<<40, int64(1)<<41
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "e-durable", ExecutorID: "durable-exec", Root: "E:/kairo", Usable: usable, Problem: map[bool]string{false: "E: is gone"}[usable], FreeBytes: &free, TotalBytes: &total}); err != nil {
			t.Fatal(err)
		}
	}
	observe(false)
	if err := store.ClaimShed(ctx, "durable-exec", "obj_1", "a-old"); !errors.Is(err, data.ErrShedRefused) {
		t.Fatalf("shed while the other copy's store is unusable: %v", err)
	}
	observe(true)
	if err := store.ClaimShed(ctx, "durable-exec", "obj_1", "a-old"); !errors.Is(err, data.ErrShedRefused) {
		t.Fatalf("shed before the other copy was read again: %v", err)
	}
	if _, err := store.testExec(`UPDATE object_copies SET checked_at=$1 WHERE object_id='obj_1' AND store_id='e-durable'`, now()); err != nil {
		t.Fatal(err)
	}
	if err := store.ClaimShed(ctx, "durable-exec", "obj_1", "a-old"); err != nil {
		t.Fatalf("shed once the other copy was read again: %v", err)
	}
}

func TestAStoreAtTheSameDirectoryIsNoOtherCopy(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "durable-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	stores := []machine.Store{
		{ID: "a-old", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "C:/_kairo-durable", Filesystem: "D:", Drain: true},
		{ID: "b-alias", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "C:/alias", Filesystem: "D:"},
		{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "durable-exec", Root: "D:/kairo", Filesystem: "D:"},
	}
	declareTestStore(t, store, stores...)
	insertPacked(t, store, "obj_1", "executor", "d-scratch", "D:/kairo", strings.Repeat("aa", 32))
	for _, s := range stores[:2] {
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,path,manifest_path,created_at,updated_at,verified_at)
			VALUES('obj_1',$1,'durable-exec',$2,'202611','verified',$3,$4,$5,$5,$5)`,
			s.ID, s.Root, s.Root+"/objects/202611/obj_1.tar.zst", s.Root+"/objects/202611/obj_1.tar.zst.files.tsv", now()); err != nil {
			t.Fatal(err)
		}
	}
	observe := func(id, root, identity string) {
		t.Helper()
		free, total := int64(1)<<40, int64(1)<<41
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: id, ExecutorID: "durable-exec", Root: root, Usable: true, FreeBytes: &free, TotalBytes: &total, RootIdentity: identity}); err != nil {
			t.Fatal(err)
		}
	}
	observe("a-old", "C:/_kairo-durable", "1:42")
	observe("b-alias", "C:/alias", "1:42")
	if err := store.ClaimShed(ctx, "durable-exec", "obj_1", "a-old"); !errors.Is(err, data.ErrShedRefused) {
		t.Fatalf("shed with its only other copy in the same directory: %v", err)
	}
	observe("b-alias", "C:/alias", "1:43")
	if err := store.ClaimShed(ctx, "durable-exec", "obj_1", "a-old"); err != nil {
		t.Fatalf("shed with another copy elsewhere: %v", err)
	}
}
