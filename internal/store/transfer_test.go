package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/data"
)

type temporalSetup struct {
	store  *Store
	object string
	wait   func() string
}

func temporalFixture(t *testing.T) temporalSetup {
	t.Helper()
	store := importFixture(t)
	ctx := context.Background()
	if err := store.UpsertNode(ctx, Node{ID: "node2", Name: "node2", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "exec2", NodeID: "node2", Kind: "linux", Attributes: json.RawMessage(`{"environment":"linux"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "win-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows","pack_addr":"192.0.2.12:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "node2", "/")
	spec := storesSpec(
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "n2-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
	)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "node2"})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	{
		total, free := int64(1<<40), int64(1<<39)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "n2-scratch", ExecutorID: "exec2", Root: "/srv/kairo-store", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "imp"
[[tasks]]
name = "build"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["build-dataset"]
cwd = "/work"
regenerable = true
[tasks.execution.executor]
labels = { environment = "windows" }
`)); err != nil {
		t.Fatal(err)
	}
	imported, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{"D:/data/shards"}, Name: "shards", RegenerableBy: "build"})
	if err != nil {
		t.Fatal(err)
	}
	object := imported[0].ObjectID
	reader := schedulerExecutionSpec("reader")
	reader.Scope.Project = "imp"
	reader.ExecutorSelector = json.RawMessage(`{"labels":{"environment":"linux"},"node":"node2"}`)
	reader.Exclusive, reader.Checkpointable, reader.Preemptible = []ExclusiveRequest{}, false, false
	reader.Inputs = []datainput.Input{{Name: "data", Data: "shards"}}
	execution, _, err := store.SubmitExecution(ctx, reader)
	if err != nil {
		t.Fatal(err)
	}
	declared, err := data.DeclaredStores(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	wait := func() string {
		t.Helper()
		why, err := data.InputsWaitTx(ctx, store.db, declared, execution.ProjectScopeID, string(reader.ExecutorSelector), `[{"name":"data","data":"shards"}]`)
		if err != nil {
			t.Fatal(err)
		}
		return why
	}
	return temporalSetup{store: store, object: object, wait: wait}
}

func temporalIdentity(t *testing.T, store *Store, object string) string {
	t.Helper()
	list := "path\tbytes\tsha256\tmtime_ns\nshard-0.bin\t4\t" + strings.Repeat("ab", 32) + "\t1\n"
	sum := sha256.Sum256([]byte(list))
	listSHA := hex.EncodeToString(sum[:])
	if err := store.RecordPack(context.Background(), data.PackMade{ObjectID: object, ExecutorID: "win-exec", ManifestPath: "D:/kairo/packs/" + object + ".tar.zst.files.tsv",
		ContentBytes: 4, Files: 1, ManifestSHA256: listSHA, Identity: true, Manifest: list}); err != nil {
		t.Fatal(err)
	}
	return listSHA
}

func TestTemporalDataBeingIdentifiedIsWaitedForNotMadeAgain(t *testing.T) {
	fx := temporalFixture(t)
	store, object, ctx := fx.store, fx.object, context.Background()
	regeneration := func() *int64 {
		t.Helper()
		var ordered *int64
		if err := store.db.QueryRowContext(ctx, `SELECT regeneration_ordinal FROM data_objects WHERE id=$1`, object).Scan(&ordered); err != nil {
			t.Fatal(err)
		}
		return ordered
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if ordered := regeneration(); ordered != nil {
		t.Fatalf("made again while its identity is being made on node: ordinal %d", *ordered)
	}
	if why := fx.wait(); !strings.Contains(why, "being identified on node before it is brought to node2") {
		t.Fatalf("wait: %q", why)
	}
	listSHA := temporalIdentity(t, store, object)
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	orders, err := store.PacksToMake(ctx, "win-exec")
	if err != nil || len(orders) != 1 || !orders[0].Transfer || orders[0].ManifestSHA256 != listSHA {
		t.Fatalf("once identified it is packed to be brought: %+v %v", orders, err)
	}
	if ordered := regeneration(); ordered != nil {
		t.Fatalf("made again: ordinal %d", *ordered)
	}
}

func TestTemporalDataIsBroughtFromWhereItIs(t *testing.T) {
	fx := temporalFixture(t)
	store, object, wait, ctx := fx.store, fx.object, fx.wait, context.Background()
	listSHA := temporalIdentity(t, store, object)
	var err error
	reconcile := func() {
		t.Helper()
		if err := store.ReconcileProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	if why := wait(); !strings.Contains(why, "being packed on node to be brought to node2") {
		t.Fatalf("wait: %q", why)
	}
	var ordered *int64
	if err = store.db.QueryRowContext(ctx, `SELECT regeneration_ordinal FROM data_objects WHERE id=$1`, object).Scan(&ordered); err != nil || ordered != nil {
		t.Fatalf("made again although it is there to bring: %v %v", ordered, err)
	}
	orders, err := store.PacksToMake(ctx, "win-exec")
	if err != nil || len(orders) != 1 || !orders[0].Transfer || orders[0].ManifestSHA256 != listSHA || orders[0].Identity {
		t.Fatalf("orders %+v %v", orders, err)
	}
	observe := func(free int64) {
		t.Helper()
		total := int64(1000)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-scratch", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
	observe(10)
	if evictions, err := store.EvictionsToMake(ctx, "win-exec", nil); err != nil || len(evictions) != 0 {
		t.Fatalf("evicted while it is moved: %+v %v", evictions, err)
	}
	observe(900)
	packSHA := strings.Repeat("cd", 32)
	made := data.PackMade{ObjectID: object, ExecutorID: "win-exec", PackPath: "D:/kairo/packs/" + object + ".tar.zst", ManifestPath: "D:/kairo/packs/" + object + ".tar.zst.files.tsv",
		PackBytes: 3, ContentBytes: 4, Files: 1, PackSHA256: packSHA, ManifestSHA256: strings.Repeat("ef", 32), Transfer: true}
	if err = store.RecordPack(ctx, made); err == nil || !strings.Contains(err.Error(), "changed since it was identified") {
		t.Fatalf("a pack listing other files: %v", err)
	}
	made.ManifestSHA256 = listSHA
	if err = store.RecordPack(ctx, made); err != nil {
		t.Fatal(err)
	}
	if copies, err := store.CopiesToMake(ctx, "win-exec"); err != nil || len(copies) != 0 {
		t.Fatalf("temporal data copied to a durable store: %+v %v", copies, err)
	}
	reconcile()
	if why := wait(); !strings.Contains(why, "being brought to node2 from node") {
		t.Fatalf("wait: %q", why)
	}
	store.WriterLockHolds()
	fetches, err := store.FetchesToMake(ctx, "exec2")
	if err != nil || len(fetches) != 1 || fetches[0].PackSHA256 != packSHA || fetches[0].Source.Addr != "192.0.2.12:7475" || fetches[0].Source.Token == "" || fetches[0].Source.Month != "" {
		t.Fatalf("fetches %+v %v", fetches, err)
	}
	if holds, _ := store.WriterLockHolds(); len(holds) != 1 || holds[0].Count != 1 {
		t.Fatalf("a fetch handed out with a token, which is written, took the writer lock %+v", holds)
	}
	if read, err := store.AuthorizePackRead(ctx, "node", object, fetches[0].Source.Token); err != nil || read.StoreID != "d-scratch" {
		t.Fatalf("pack read %+v %v", read, err)
	}
	if err = store.RecordFetch(ctx, data.FetchMade{ObjectID: object, StoreID: "n2-scratch", ExecutorID: "exec2", Path: "/srv/kairo-store/inputs/" + object, Bytes: 4}); err != nil {
		t.Fatal(err)
	}
	if why := wait(); why != "" {
		t.Fatalf("still waiting once brought: %q", why)
	}
	reconcile()
	orders, err = store.PacksToMake(ctx, "win-exec")
	if err != nil || len(orders) != 1 || !orders[0].Drop {
		t.Fatalf("orders %+v %v", orders, err)
	}
	if err = store.RecordPack(ctx, data.PackMade{ObjectID: object, ExecutorID: "win-exec", Dropped: true}); err != nil {
		t.Fatal(err)
	}
	var transfer, path *string
	var manifest string
	if err = store.db.QueryRowContext(ctx, `SELECT transfer_state,pack_path,manifest_sha256 FROM data_objects WHERE id=$1`, object).Scan(&transfer, &path, &manifest); err != nil || transfer != nil || path != nil || manifest != listSHA {
		t.Fatalf("after the pack was removed: %v %v %s %v", transfer, path, manifest, err)
	}
	if orders, err = store.PacksToMake(ctx, "win-exec"); err != nil || len(orders) != 0 {
		t.Fatalf("orders %+v %v", orders, err)
	}
	var trimmed int64
	if err = store.db.QueryRowContext(ctx, `SELECT requested_bytes FROM node_trims WHERE node_id='node'`).Scan(&trimmed); err != nil || trimmed != 3 {
		t.Fatalf("the node of the removed pack asked to trim %d bytes: %v", trimmed, err)
	}
}

func TestTemporalDataIsNotPackedToBeBroughtWhereItCannotBeHeld(t *testing.T) {
	fx := temporalFixture(t)
	store, object, ctx := fx.store, fx.object, context.Background()
	temporalIdentity(t, store, object)
	content := int64(113_700_000_000)
	if _, err := store.testExec(`UPDATE data_objects SET content_bytes=$1 WHERE id=$2`, content, object); err != nil {
		t.Fatal(err)
	}
	observe := func(free int64) {
		t.Helper()
		total := int64(1 << 40)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "n2-scratch", ExecutorID: "exec2", Root: "/srv/kairo-store", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
	transfers := func() int {
		t.Helper()
		if err := store.ReconcileProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
		orders, err := store.PacksToMake(ctx, "win-exec")
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, o := range orders {
			if o.Transfer {
				n++
			}
		}
		return n
	}
	insertPacked(t, store, "obj_held", "exec2", "n2-scratch", "/srv/kairo-store", strings.Repeat("cd", 32))
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at)
		VALUES('obj_held','n2-scratch','exec2','/srv/kairo-store','/srv/kairo-store/inputs/obj_held','fetching',0,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	observe(100_000_000_000)
	if n := transfers(); n != 0 {
		t.Fatalf("a %d byte object packed to be brought to a store with 100 GB of room", content)
	}
	if why := fx.wait(); strings.Contains(why, "being packed") || !strings.Contains(why, "not packed to be brought to node2: node2 cannot hold it") ||
		!strings.Contains(why, "store n2-scratch:") || !strings.Contains(why, "being fetched there: obj_held") {
		t.Fatalf("waits for %q", why)
	}
	if _, err := store.testExec(`DELETE FROM object_placements WHERE object_id='obj_held'`); err != nil {
		t.Fatal(err)
	}
	observe(400_000_000_000)
	if n := transfers(); n != 1 {
		t.Fatalf("not packed to be brought once there is room: %d", n)
	}
	if _, err := store.testExec(`UPDATE data_objects SET transfer_state=NULL WHERE id=$1`, object); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO coordination_events(event_type,aggregate_type,aggregate_id,payload_json,created_at) VALUES('fetch_dropped','object',$1,$2,$3)`,
		object, `{"store_id":"n2-scratch","reason":"the store cannot hold it: 202452218936 bytes to bring; store n2-scratch: 127383024308 bytes free after what it leaves free and its other fetches, 73430920281 it could evict"}`, now()); err != nil {
		t.Fatal(err)
	}
	if n := transfers(); n != 0 {
		t.Fatalf("packed again to be brought where its fetch was refused within the hour")
	}
	if why := fx.wait(); !strings.Contains(why, "not packed to be brought to node2: a fetch of it to n2-scratch was refused") {
		t.Fatalf("waits for %q", why)
	}
}

func TestTemporalDataFetchedByHandIsPackedBroughtAndThenLetGo(t *testing.T) {
	fx := temporalFixture(t)
	store, object, ctx := fx.store, fx.object, context.Background()
	listSHA := temporalIdentity(t, store, object)
	if _, err := store.testExec(`UPDATE execution_requests SET inputs_json=NULL`); err != nil {
		t.Fatal(err)
	}
	reconcile := func() {
		t.Helper()
		if err := store.ReconcileProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
	}
	asked := func() int {
		t.Helper()
		var n int
		if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM manual_fetches WHERE object_id=$1`, object).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	fetched, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{object}})
	if err != nil || len(fetched) != 1 || !fetched[0].Ordered || asked() != 1 {
		t.Fatalf("fetched %+v %v, asked %d", fetched, err, asked())
	}
	status, err := store.DataPlacement(ctx, object, "node2")
	if err != nil || status.State != "fetching" || !strings.Contains(status.Detail, "being packed on node to be brought to node2") {
		t.Fatalf("placement %+v %v", status, err)
	}
	orders, err := store.PacksToMake(ctx, "win-exec")
	if err != nil || len(orders) != 1 || !orders[0].Transfer {
		t.Fatalf("orders %+v %v", orders, err)
	}
	packSHA := strings.Repeat("cd", 32)
	if err = store.RecordPack(ctx, data.PackMade{ObjectID: object, ExecutorID: "win-exec", PackPath: "D:/kairo/packs/" + object + ".tar.zst", ManifestPath: "D:/kairo/packs/" + object + ".tar.zst.files.tsv",
		PackBytes: 3, ContentBytes: 4, Files: 1, PackSHA256: packSHA, ManifestSHA256: listSHA, Transfer: true}); err != nil {
		t.Fatal(err)
	}
	reconcile()
	reconcile()
	var transfer *string
	if err = store.db.QueryRowContext(ctx, `SELECT transfer_state FROM data_objects WHERE id=$1`, object).Scan(&transfer); err != nil || transfer == nil || *transfer != "packed" {
		t.Fatalf("a transfer fetched by hand dropped before it was brought: %v %v", transfer, err)
	}
	fetches, err := store.FetchesToMake(ctx, "exec2")
	if err != nil || len(fetches) != 1 || fetches[0].PackSHA256 != packSHA {
		t.Fatalf("fetches %+v %v", fetches, err)
	}
	if err = store.RecordFetch(ctx, data.FetchMade{ObjectID: object, StoreID: "n2-scratch", ExecutorID: "exec2", Path: "/srv/kairo-store/inputs/" + object, Bytes: 4}); err != nil {
		t.Fatal(err)
	}
	if status, err = store.DataPlacement(ctx, object, "node2"); err != nil || status.State != "ready" {
		t.Fatalf("placement once brought %+v %v", status, err)
	}
	reconcile()
	if asked() != 0 {
		t.Fatal("the fetch asked by hand kept once its object was brought")
	}
	if orders, err = store.PacksToMake(ctx, "win-exec"); err != nil || len(orders) != 1 || !orders[0].Drop {
		t.Fatalf("the transfer not let go once brought: %+v %v", orders, err)
	}
	if _, err := store.testExec(`INSERT INTO manual_fetches(object_id,node_id,until,created_at) VALUES($1,'node3','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')`, object); err != nil {
		t.Fatal(err)
	}
	reconcile()
	if asked() != 0 {
		t.Fatal("a fetch asked by hand kept past its time")
	}
}

type roomSetup struct {
	observe func()
	room    func() int64
	fetch   func(id, storeID, root string, bytes int64)
}

func storesOnNode2(t *testing.T, stores int) (*Store, roomSetup) {
	t.Helper()
	fx := temporalFixture(t)
	store, ctx := fx.store, context.Background()
	spec := storesSpec([]machine.Store{
		{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
		{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
		{ID: "n2-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
		{ID: "n2-other", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/other", Filesystem: "/"},
	}[:2+stores]...)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "node2"})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	return store, roomSetup{
		observe: func() {
			t.Helper()
			total, free := int64(1<<40), int64(1<<39)
			for _, s := range []struct{ id, root string }{{"n2-scratch", "/srv/kairo-store"}, {"n2-other", "/srv/other"}}[:stores] {
				if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: s.id, ExecutorID: "exec2", Root: s.root, Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
					t.Fatal(err)
				}
			}
		},
		room: func() int64 {
			t.Helper()
			declared, err := data.DeclaredStores(ctx, store.db)
			if err != nil {
				t.Fatal(err)
			}
			r, ok, err := data.NodeRoomTx(ctx, store.db, declared, "node2")
			if err != nil || !ok || !r.Known {
				t.Fatalf("room %+v %v %v", r, ok, err)
			}
			return r.Free
		},
		fetch: func(id, storeID, root string, bytes int64) {
			t.Helper()
			insertPacked(t, store, id, "win-exec", "d-scratch", "D:/kairo", strings.Repeat("cd", 32))
			if _, err := store.testExec(`UPDATE data_objects SET content_bytes=$1 WHERE id=$2`, bytes, id); err != nil {
				t.Fatal(err)
			}
			if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at)
				VALUES($1,$2,'exec2',$3,$3||'/inputs/'||$1,'fetching',0,$4,$4)`, id, storeID, root, now()); err != nil {
				t.Fatal(err)
			}
		},
	}
}

func TestTheRoomOfAStoreCountsAFetchThatLandedSinceItWasObserved(t *testing.T) {
	store, fx := storesOnNode2(t, 1)
	fx.observe()
	before := fx.room()
	const landed = int64(100 << 30)
	fx.fetch("obj_landed", "n2-scratch", "/srv/kairo-store", landed)
	if got := fx.room(); got != before-landed {
		t.Fatalf("room with a fetch under way: %d, not %d", got, before-landed)
	}
	if _, err := store.testExec(`UPDATE object_placements SET state='ready',bytes=$1,ready_at=$2 WHERE object_id='obj_landed'`, landed, now()); err != nil {
		t.Fatal(err)
	}
	if got := fx.room(); got != before-landed {
		t.Fatalf("room once the fetch landed, before the store is observed again: %d, not %d", got, before-landed)
	}
	fx.observe()
	if got := fx.room(); got != before {
		t.Fatalf("room once the store is observed again: %d, not %d", got, before)
	}
}

func TestTheRoomOfAStoreCountsTheFetchesOfTheOtherStoresOnItsFilesystem(t *testing.T) {
	_, fx := storesOnNode2(t, 2)
	fx.observe()
	before := fx.room()
	const other = int64(50 << 30)
	fx.fetch("obj_other", "n2-other", "/srv/other", other)
	if got := fx.room(); got != before-other {
		t.Fatalf("room with a fetch to another store on its filesystem: %d, not %d", got, before-other)
	}
}
