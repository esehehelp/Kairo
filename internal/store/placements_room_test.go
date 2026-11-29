package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

// An object is brought to the volatile store of the node with the most room
// for its pack and unpacked tree (the first by id among equals); a fetch
// long waiting on a store without room moves to one with room (event
// fetch_moved), and is ordered there.
func TestAFetchGoesWhereThereIsRoom(t *testing.T) {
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
	addTestDisk(t, store, "node2", "/big")
	spec := storesSpec(
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "a-small", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/", ReserveFreeBytes: 1000},
		machine.Store{ID: "b-big", Class: machine.StoreVolatile, Node: "node2", Root: "/big/kairo-store", Filesystem: "/big"},
	)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "node2"})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("ab", 32)
	packed := func(path, name string) string {
		t.Helper()
		imported, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{path}, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		id := imported[0].ObjectID
		if err = store.RecordPack(ctx, data.PackMade{ObjectID: id, ExecutorID: "win-exec", PackPath: "D:/kairo/packs/" + id + ".tar.zst",
			ManifestPath: "D:/kairo/packs/" + id + ".tar.zst.files.tsv", PackBytes: 100, ContentBytes: 900, Files: 3, PackSHA256: sha, ManifestSHA256: sha}); err != nil {
			t.Fatal(err)
		}
		copies, err := store.CopiesToMake(ctx, "win-exec")
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range copiesOnly(copies) {
			p := "E:/kairo/objects/" + c.Month + "/" + c.ObjectID + ".tar.zst"
			if err = store.RecordCopy(ctx, data.CopyMade{ObjectID: c.ObjectID, StoreID: "e-durable", ExecutorID: "win-exec", Path: p, ManifestPath: p + ".files.tsv",
				Bytes: c.PackBytes, SHA256: c.PackSHA256, ManifestSHA256: c.ManifestSHA256}); err != nil {
				t.Fatal(err)
			}
		}
		return id
	}
	first := packed("D:/data/first", "first")
	second := packed("D:/data/second", "second")
	storeOf := func(objectID string) string {
		t.Helper()
		var storeID string
		if err := store.db.QueryRowContext(ctx, `SELECT store_id FROM object_placements WHERE object_id=$1`, objectID).Scan(&storeID); err != nil {
			t.Fatal(err)
		}
		return storeID
	}
	// never reported: taken as having room; the first by id
	if _, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{first}}); err != nil {
		t.Fatal(err)
	}
	if got := storeOf(first); got != "a-small" {
		t.Fatalf("first fetch on %s", got)
	}
	// a-small has room for the 900-byte tree, but not also its 100-byte pack.
	free, total := int64(data.MinFetchHeadroom+950), int64(2*data.MinFetchHeadroom)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "a-small", ExecutorID: "exec2", Root: "/srv/kairo-store", Usable: true, FreeBytes: &free, TotalBytes: &total}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{second}}); err != nil {
		t.Fatal(err)
	}
	if got := storeOf(second); got != "b-big" {
		t.Fatalf("a fetch ordered onto %s, which has no room for it", got)
	}
	// the first one, ordered on a-small, is moved only once it has waited
	orders, err := store.FetchesToMake(ctx, "exec2")
	if err != nil {
		t.Fatal(err)
	}
	if got := storeOf(first); got != "a-small" {
		t.Fatalf("a fetch just ordered was moved to %s", got)
	}
	old := time.Now().Add(-2 * data.FetchMoveAfter).In(time.FixedZone("", 12*3600)).Format(time.RFC3339Nano)
	if _, err = store.testExec(`UPDATE object_placements SET created_at=$1 WHERE object_id=$2`, old, first); err != nil {
		t.Fatal(err)
	}
	if orders, err = store.FetchesToMake(ctx, "exec2"); err != nil {
		t.Fatal(err)
	}
	if got := storeOf(first); got != "b-big" {
		t.Fatalf("a fetch long waiting for room stayed on %s", got)
	}
	for _, o := range orders {
		if o.ObjectID == first && (o.StoreID != "b-big" || o.Root != "/big/kairo-store") {
			t.Fatalf("the moved fetch is ordered %+v", o)
		}
	}
	var events int
	if err = store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM coordination_events WHERE event_type='fetch_moved' AND aggregate_id=$1`, first).Scan(&events); err != nil || events != 1 {
		t.Fatalf("fetch_moved events %d %v", events, err)
	}
	// both with room: the one with the most, whatever its id (the volatile stores of a node are one pool)
	report := func(storeID, root string, room int64) {
		t.Helper()
		free := data.MinFetchHeadroom + room
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: storeID, ExecutorID: "exec2", Root: root, Usable: true, FreeBytes: &free, TotalBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
	report("a-small", "/srv/kairo-store", 1500)
	report("b-big", "/big/kairo-store", 5000)
	third := packed("D:/data/third", "third")
	if _, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{third}}); err != nil {
		t.Fatal(err)
	}
	if got := storeOf(third); got != "b-big" {
		t.Fatalf("a fetch went to %s, not the store with the most room", got)
	}
	// b-big has 2000 bytes left after its three pending fetches, not 2300.
	report("a-small", "/srv/kairo-store", 2150)
	fourth := packed("D:/data/fourth", "fourth")
	if _, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{fourth}}); err != nil {
		t.Fatal(err)
	}
	if got := storeOf(fourth); got != "a-small" {
		t.Fatalf("a fetch went to %s, not the store with the most room", got)
	}
}

// A durable store's room counts the copies verified there since its free
// bytes were last reported: a report minutes old does not let copies
// overrun its reserve.
func TestCopiesVerifiedSinceTheLastReportCountAgainstTheRoom(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "durable-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "c-durable", Class: machine.StoreDurable, Node: "node", Root: "C:/_kairo-durable", Filesystem: "D:", ReserveFreeBytes: 1000},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
	)
	// room for one pack of 100 bytes on c-durable
	free, total := int64(1150), int64(10000)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "c-durable", ExecutorID: "durable-exec", Root: "C:/_kairo-durable", Usable: true, FreeBytes: &free, TotalBytes: &total}); err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("aa", 32)
	insertPacked(t, store, "obj_a", "executor", "d-scratch", "D:/kairo", sha)
	orders, err := store.CopiesToMake(ctx, "durable-exec")
	if orders = copiesOnly(orders); err != nil || len(orders) != 1 || orders[0].StoreID != "c-durable" {
		t.Fatalf("first %+v %v", orders, err)
	}
	if err = store.RecordCopy(ctx, data.CopyMade{ObjectID: "obj_a", StoreID: "c-durable", ExecutorID: "durable-exec", Path: "C:/_kairo-durable/objects/202611/obj_a.tar.zst",
		ManifestPath: "C:/_kairo-durable/objects/202611/obj_a.tar.zst.files.tsv", Bytes: 100, SHA256: sha, ManifestSHA256: sha}); err != nil {
		t.Fatal(err)
	}
	// no new report: the copy just verified still takes its room
	insertPacked(t, store, "obj_b", "executor", "d-scratch", "D:/kairo", sha)
	orders, err = store.CopiesToMake(ctx, "durable-exec")
	for _, o := range copiesOnly(orders) {
		if o.ObjectID == "obj_b" && o.StoreID != "e-durable" {
			t.Fatalf("obj_b went to %s past its reserve: %+v", o.StoreID, orders)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
}

// A store being moved takes nothing new, and what it holds is not on its
// node for a fetch: no input is read from it until the move is done, hours
// later maybe. The object is brought to another store of the node, and a
// fetch ordered onto its new root moves to another one at once.
func TestAStoreBeingMovedTakesNoFetch(t *testing.T) {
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
	addTestDisk(t, store, "node2", "/big")
	spec := func(a machine.Store) machine.Spec {
		s := storesSpec(
			machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
			machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
			a,
			machine.Store{ID: "b-other", Class: machine.StoreVolatile, Node: "node2", Root: "/big/kairo-store", Filesystem: "/big"},
		)
		s.Nodes = append(s.Nodes, machine.Node{ID: "node2"})
		return s
	}
	a := machine.Store{ID: "a-moved", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"}
	if _, err := store.ApplyMachines(ctx, spec(a), false); err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("ab", 32)
	packed := func(path, name string) string {
		t.Helper()
		imported, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{path}, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		id := imported[0].ObjectID
		if err = store.RecordPack(ctx, data.PackMade{ObjectID: id, ExecutorID: "win-exec", PackPath: "D:/kairo/packs/" + id + ".tar.zst",
			ManifestPath: "D:/kairo/packs/" + id + ".tar.zst.files.tsv", PackBytes: 100, ContentBytes: 900, Files: 3, PackSHA256: sha, ManifestSHA256: sha}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	placedOn := func(objectID string) []string {
		t.Helper()
		var out []string
		if err := eachRow(ctx, store.db, `SELECT store_id||':'||state FROM object_placements WHERE object_id=$1 ORDER BY store_id`, []any{objectID}, func(rows *sql.Rows) error {
			var s string
			if err := rows.Scan(&s); err != nil {
				return err
			}
			out = append(out, s)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	first := packed("D:/data/first", "first")
	if _, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{first}}); err != nil {
		t.Fatal(err)
	}
	if got := placedOn(first); len(got) != 1 || got[0] != "a-moved:fetching" {
		t.Fatalf("first placed %v", got)
	}
	if _, err := store.testExec(`UPDATE object_placements SET state='ready' WHERE object_id=$1`, first); err != nil {
		t.Fatal(err)
	}
	// a-moved is moved to /big, and has more room than b-other there
	a.Root, a.Filesystem, a.MovedFrom = "/big/kairo-a", "/big", "/srv/kairo-store"
	if _, err := store.ApplyMachines(ctx, spec(a), false); err != nil {
		t.Fatal(err)
	}
	little, lots := int64(data.MinFetchHeadroom+5000), int64(data.MinFetchHeadroom+1<<30)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "b-other", ExecutorID: "exec2", Root: "/big/kairo-store", Usable: true, FreeBytes: &little, TotalBytes: &lots}); err != nil {
		t.Fatal(err)
	}
	fetched, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{first}})
	if err != nil || len(fetched) != 1 || !fetched[0].Ordered {
		t.Fatalf("an object on a store being moved is not brought elsewhere: %+v %v", fetched, err)
	}
	if got := placedOn(first); len(got) != 2 || got[1] != "b-other:fetching" {
		t.Fatalf("first placed %v", got)
	}
	// its status is the fetch, not the old root's path it is not read at
	if st, err := store.DataPlacement(ctx, first, "node2"); err != nil || st.State != "fetching" || st.Path != "" {
		t.Fatalf("placement status %+v %v", st, err)
	}
	second := packed("D:/data/second", "second")
	if _, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{second}}); err != nil {
		t.Fatal(err)
	}
	if got := placedOn(second); len(got) != 1 || got[0] != "b-other:fetching" {
		t.Fatalf("a fetch ordered onto a store being moved: %v", got)
	}
	// one ordered onto its new root before (as a fetch did then) moves at once
	third := packed("D:/data/third", "third")
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES($1,'a-moved','exec2','/big/kairo-a',$2,'fetching',$3,$3)`,
		third, "/big/kairo-a/inputs/"+third, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FetchesToMake(ctx, "exec2"); err != nil {
		t.Fatal(err)
	}
	if got := placedOn(third); len(got) != 1 || got[0] != "b-other:fetching" {
		t.Fatalf("a fetch onto a store being moved stayed: %v", got)
	}
	// one ordered onto its old root before the move, the object brought to
	// another store since: dropped once it has waited (the move waits for
	// it otherwise, and nothing fetches to a store being moved)
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES($1,'a-moved','exec2','/srv/kairo-store',$2,'fetching',$3,$3)`,
		second, "/srv/kairo-store/inputs/"+second, time.Now().Add(-2*data.FetchMoveAfter).UTC().Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.FetchesToMake(ctx, "exec2"); err != nil {
		t.Fatal(err)
	}
	if got := placedOn(second); len(got) != 1 || got[0] != "b-other:fetching" {
		t.Fatalf("a stale fetch to the old root stays: %v", got)
	}
}
