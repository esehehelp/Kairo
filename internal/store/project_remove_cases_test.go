package store

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func importProjectObject(t *testing.T, store *Store, id, set string, args ...any) {
	t.Helper()
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,pack_path,project_scope_id,state,name,created_at,updated_at)
		SELECT $1,'import',$1,'d-scratch','win-exec','D:/kairo','D:/data/'||$1,'D:/kairo/packs/'||$1||'.tar.zst',id,'packed',$1,$2,$2 FROM coordination_scopes WHERE kind='project' AND external_key='imp'`, id, now()); err != nil {
		t.Fatal(err)
	}
	if set != "" {
		if _, err := store.testExec(`UPDATE data_objects SET `+set+` WHERE id=$1`, append([]any{id}, args...)...); err != nil {
			t.Fatal(err)
		}
	}
}

func removableImp(t *testing.T, store *Store) {
	t.Helper()
	ctx := context.Background()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CancelTask(ctx, "imp", "noop", "tester", false); err != nil {
		t.Fatal(err)
	}
}

func TestThePackOfAnImportWhoseDirectoryWentIsDeletedOnceCopiedAndHoldsTheRemovalTillThen(t *testing.T) {
	store := importFixture(t)
	removableImp(t, store)
	ctx := context.Background()
	importProjectObject(t, store, "obj_gone", "delete_source=TRUE")
	if err := store.InputGone(ctx, "win-exec", "obj_gone", "D:/data/obj_gone"); err != nil {
		t.Fatal(err)
	}
	if err := store.SettleDeletion(ctx, data.ObjectDeletion{ObjectID: "obj_gone", ExecutorID: "win-exec", State: data.SourceKept}); err == nil {
		t.Fatal("the pack of a gone import, not copied yet, recorded removed")
	}
	var recorded bool
	if err := store.db.QueryRow(`SELECT pack_path IS NOT NULL FROM data_objects WHERE id='obj_gone'`).Scan(&recorded); err != nil || !recorded {
		t.Fatalf("its pack, the only data, no longer recorded: %v", err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "obj_gone has its pack on its node still") {
		t.Fatalf("removed with the pack of an import whose directory went on its node: %v", err)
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
		t.Fatalf("its pack deleted before it is copied: %+v", orders)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at) VALUES('obj_gone','e-durable','win-exec','E:/kairo','202612','verified',$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	orders := ordered()
	if len(orders) != 1 || orders[0].ObjectID != "obj_gone" || orders[0].DeleteSource || orders[0].Kind != data.ObjectImport {
		t.Fatalf("orders once copied %+v: only its pack is deleted, never its path", orders)
	}
	if _, err := store.testExec(`UPDATE object_copies SET check_problem='read back wrong' WHERE object_id='obj_gone'`); err != nil {
		t.Fatal(err)
	}
	if err := store.SettleDeletion(ctx, data.ObjectDeletion{ObjectID: "obj_gone", ExecutorID: "win-exec", State: data.SourceKept, Reason: "imported without delete_source: left where it is"}); err != nil {
		t.Fatal(err)
	}
	var source string
	var packHere bool
	if err := store.db.QueryRow(`SELECT source_state,pack_path IS NOT NULL FROM data_objects WHERE id='obj_gone'`).Scan(&source, &packHere); err != nil || source != data.SourceDeleted || packHere {
		t.Fatalf("settled: source %s, pack still recorded %v, %v", source, packHere, err)
	}
	if orders := ordered(); len(orders) != 0 {
		t.Fatalf("ordered again once its pack went: %+v", orders)
	}
	if got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); err != nil || got.Removed || got.Waiting != 1 {
		t.Fatalf("removal once its pack went, waiting for its copy: %+v %v", got, err)
	}
}

func TestAPackIsSeenOnItsNodeThroughACaseOnlyDifferenceOrAStoreMove(t *testing.T) {
	store := importFixture(t)
	removableImp(t, store)
	ctx := context.Background()
	importProjectObject(t, store, "obj_case", `root='d:/Kairo',source_state='present'`)
	refused := func(when string) {
		t.Helper()
		if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "obj_case has its pack on its node still") {
			t.Fatalf("removed with its pack on its node, %s: %v", when, err)
		}
	}
	refused("its root differing from the store's in case only")
	if _, err := store.testExec(`UPDATE machine_stores SET declaration_json=(declaration_json::jsonb||'{"root":"G:/kairo","moved_from":"D:/kairo"}'::jsonb)::text WHERE id='d-scratch'`); err != nil {
		t.Fatal(err)
	}
	refused("its store moving from the root it is on")
}

func TestAStoreIdIsNotDeclaredOnAnotherNodeWhileTheDataOfTheNodeThatHadItIsLeft(t *testing.T) {
	store := importFixture(t)
	addOtherNode(t, store, "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "other-exec", NodeID: "other", Kind: "windows", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	importProjectObject(t, store, "obj_left", `source_state='present'`)
	importProjectObject(t, store, "obj_owned", `source_state='kept'`)
	importProjectObject(t, store, "obj_managed", `kind='output',source_state='kept'`)
	moved := machine.Spec{Stores: []machine.Store{
		{ID: "d-scratch", Class: machine.StoreVolatile, Node: "other", Executor: "other-exec", Root: "D:/kairo", Filesystem: "D:"},
		{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
	}, Nodes: []machine.Node{{ID: "node", GPUs: []string{"GPU-0"}}}}
	if _, err := store.ApplyMachines(ctx, moved, true); !errors.Is(err, ErrMachineConflict) || !strings.Contains(err.Error(), "d-scratch (data on it is recorded for node node)") {
		t.Fatalf("a store id moved to another node with a pack of the node that had it left: %v", err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted' WHERE id='obj_left'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyMachines(ctx, moved, true); !errors.Is(err, ErrMachineConflict) || !strings.Contains(err.Error(), "d-scratch (data on it is recorded for node node)") {
		t.Fatalf("a store id moved to another node with a kept output of the node that had it left: %v", err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted' WHERE id='obj_managed'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyMachinesForced(ctx, moved, true, true); err != nil {
		t.Fatalf("moved once nothing of the node that had it is left: %v", err)
	}
}

func TestACopyWhoseSourceStoreIsNoLongerDeclaredIsDroppedAndNoneIsScheduled(t *testing.T) {
	store := importFixture(t)
	removableImp(t, store)
	ctx := context.Background()
	sums := `,pack_sha256='` + strings.Repeat("ab", 32) + `',manifest_sha256='` + strings.Repeat("cd", 32) + `'`
	importProjectObject(t, store, "obj_orphan", `store_id='gone-scratch',root='F:/kairo',source_state='present',lifecycle='durable',pack_bytes=10`+sums)
	importProjectObject(t, store, "obj_unreached", `store_id='gone-scratch',root='F:/kairo',source_state='present',lifecycle='durable',pack_bytes=10`+sums)
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at) VALUES('obj_orphan','e-durable','win-exec','E:/kairo','202612','copying',$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "obj_orphan is being copied") {
		t.Fatalf("the copy's refusal before its row is cleared: %v", err)
	}
	orders, err := store.CopiesToMake(ctx, "win-exec")
	if err != nil {
		t.Fatal(err)
	}
	if i := slices.IndexFunc(orders, func(o data.CopyOrder) bool { return o.ObjectID == "obj_orphan" }); i < 0 || !orders[i].Abandon {
		t.Fatalf("orders %+v: the copy whose source store went is to be abandoned", orders)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "obj_orphan is being copied") {
		t.Fatalf("removed before the executor said the copy is abandoned (it may have been made): %v", err)
	}
	reserved := orders[slices.IndexFunc(orders, func(o data.CopyOrder) bool { return o.ObjectID == "obj_orphan" })].Reserved
	for _, c := range []struct{ executor, reserved string }{{"other-exec", reserved}, {"win-exec", "2026-01-01T00:00:00Z"}, {"win-exec", ""}} {
		_ = store.AbandonCopy(ctx, c.executor, "obj_orphan", "e-durable", c.reserved)
		var left int
		if err := store.db.QueryRow(`SELECT COUNT(*) FROM object_copies WHERE object_id='obj_orphan'`).Scan(&left); err != nil || left != 1 {
			t.Fatalf("abandoned by %s for the copy reserved %q, not this one: %d left %v", c.executor, c.reserved, left, err)
		}
	}
	if err := store.AbandonCopy(ctx, "win-exec", "obj_orphan", "e-durable", reserved); err != nil {
		t.Fatal(err)
	}
	var copies int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM object_copies WHERE object_id IN('obj_orphan','obj_unreached')`).Scan(&copies); err != nil || copies != 0 {
		t.Fatalf("%d copies left or scheduled from a store no longer declared %v", copies, err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM coordination_events WHERE event_type='copy_ordered' AND aggregate_id='obj_unreached'`).Scan(&copies); err != nil || copies != 0 {
		t.Fatalf("a copy ordered from a store no longer declared %d times %v", copies, err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); err != nil {
		t.Fatalf("removal once the copy that could not be made is dropped: %v", err)
	}
}

func TestTheLastCopyOfARemovedProjectsDataIsShedWithoutItsFileList(t *testing.T) {
	store := importFixture(t)
	removableImp(t, store)
	ctx := context.Background()
	importProjectObject(t, store, "obj_huge", `source_state='deleted',pack_path=NULL,pack_bytes=10,lifecycle='durable'`)
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at) VALUES('obj_huge','e-durable','win-exec','E:/kairo','202612','verified',$1,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "imp", Actor: "tester"}); err != nil || got.Removed || got.Dropped != 1 {
		t.Fatalf("removal %+v %v", got, err)
	}
	orders, err := store.CopiesToMake(ctx, "win-exec")
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(orders, func(o data.CopyOrder) bool { return o.ObjectID == "obj_huge" && o.Shed })
	if i < 0 || orders[i].SendList {
		t.Fatalf("shed orders %+v: a removed project's file list is not asked for", orders)
	}
	if err := store.ClaimShed(ctx, "win-exec", "obj_huge", "e-durable"); err != nil {
		t.Fatalf("the last copy of a removed project's data with no file list kept: %v", err)
	}
}

func TestAProjectWhoseGangNeverRanIsRemoved(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	forceProject(t, store, false)
	ctx := context.Background()
	scope := taskScopeID(t, store, "orchestrated", "work", "job")
	if _, err := store.ForcePauseScope(ctx, scope, "tester", "force-1", ForceStopSpec{GraceSeconds: 30}); err != nil {
		t.Fatal(err)
	}
	reconcilePauses(t, store)
	for _, task := range []string{"job", "after"} {
		if _, err := store.CancelTask(ctx, "orchestrated", task, "tester", false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`INSERT INTO execution_gangs(id,leader_execution_id,size,created_at) SELECT 'gang_unplaced',id,2,$1 FROM execution_requests WHERE project_scope_id=(SELECT id FROM coordination_scopes WHERE kind='project' AND external_key='orchestrated')`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO gang_members(gang_id,rank,execution_id) SELECT id,0,leader_execution_id FROM execution_gangs WHERE id='gang_unplaced'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO gang_placements(id,gang_id,state,master_addr,master_port,master_node_id,created_at,updated_at) VALUES('placed','gang_unplaced','aborted','x',1,'node',$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "orchestrated", Actor: "tester"}); !errors.Is(err, ErrProjectRemovalRefused) || !strings.Contains(err.Error(), "ran or were placed") {
		t.Fatalf("removed though its gang was placed: %v", err)
	}
	if _, err := store.testExec(`DELETE FROM gang_placements WHERE id='placed'`); err != nil {
		t.Fatal(err)
	}
	if got, err := store.RemoveProject(ctx, RemoveProjectRequest{Project: "orchestrated", Actor: "tester"}); err != nil || !got.Removed {
		t.Fatalf("removal of a project whose gang never ran: %+v %v", got, err)
	}
	var gangs int
	if err := store.db.QueryRow(`SELECT (SELECT COUNT(*) FROM execution_gangs)+(SELECT COUNT(*) FROM gang_members)`).Scan(&gangs); err != nil || gangs != 0 {
		t.Fatalf("gang rows left %d %v", gangs, err)
	}
}

func TestAnAbandonmentReplayedAfterItsCopyWentBackToCopyingLeavesIt(t *testing.T) {
	store := importFixture(t)
	removableImp(t, store)
	ctx := context.Background()
	sums := `,pack_sha256='` + strings.Repeat("ab", 32) + `',manifest_sha256='` + strings.Repeat("cd", 32) + `'`
	importProjectObject(t, store, "obj_back", `store_id='f-scratch',root='F:/kairo',source_state='present',lifecycle='durable',pack_bytes=10`+sums)
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at) VALUES('obj_back','e-durable','win-exec','E:/kairo','202612','copying',$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	orderOf := func() data.CopyOrder {
		t.Helper()
		orders, err := store.CopiesToMake(ctx, "win-exec")
		if err != nil {
			t.Fatal(err)
		}
		i := slices.IndexFunc(orders, func(o data.CopyOrder) bool { return o.ObjectID == "obj_back" })
		if i < 0 {
			t.Fatalf("no order for obj_back: %+v", orders)
		}
		return orders[i]
	}
	abandon := orderOf()
	if !abandon.Abandon || abandon.Reserved == "" {
		t.Fatalf("order while its source store is not declared: %+v", abandon)
	}
	addTestDisk(t, store, "node", "F:")
	declareTestStore(t, store,
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "f-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "F:/kairo", Filesystem: "F:"},
	)
	if again := orderOf(); again.Abandon {
		t.Fatalf("order once its source store is declared again: %+v", again)
	}
	declareTestStore(t, store,
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
	)
	if err := store.AbandonCopy(ctx, "win-exec", "obj_back", "e-durable", abandon.Reserved); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM object_copies WHERE object_id='obj_back' AND state='copying'`).Scan(&left); err != nil || left != 1 {
		t.Fatalf("a late abandonment took the copy that went back to copying: %d left %v", left, err)
	}
}
