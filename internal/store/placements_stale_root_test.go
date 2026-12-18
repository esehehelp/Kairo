package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

type staleRootFixture struct {
	t     *testing.T
	store *Store
	spec  func(a machine.Store, more ...machine.Store) machine.Spec
}

func newStaleRootFixture(t *testing.T) (*staleRootFixture, machine.Store) {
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
	addTestDisk(t, store, "node2", "/big")
	f := &staleRootFixture{t: t, store: store, spec: func(a machine.Store, more ...machine.Store) machine.Spec {
		s := storesSpec(append([]machine.Store{
			{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
			{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
			a,
		}, more...)...)
		s.Nodes = append(s.Nodes, machine.Node{ID: "node2"})
		return s
	}}
	a := machine.Store{ID: "a-only", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"}
	if _, err := store.ApplyMachines(ctx, f.spec(a), false); err != nil {
		t.Fatal(err)
	}
	return f, a
}

func (f *staleRootFixture) fetching(name string) string {
	f.t.Helper()
	ctx := context.Background()
	imported, err := f.store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{"D:/data/" + name}, Name: name})
	if err != nil {
		f.t.Fatal(err)
	}
	id := imported[0].ObjectID
	sha := strings.Repeat("ab", 32)
	if err = f.store.RecordPack(ctx, data.PackMade{ObjectID: id, ExecutorID: "win-exec", PackPath: "D:/kairo/packs/" + id + ".tar.zst",
		ManifestPath: "D:/kairo/packs/" + id + ".tar.zst.files.tsv", PackBytes: 100, ContentBytes: 900, Files: 3, PackSHA256: sha, ManifestSHA256: sha}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{id}}); err != nil {
		f.t.Fatal(err)
	}
	if got := f.placed(id); len(got) != 1 || got[0] != "a-only:/srv/kairo-store" {
		f.t.Fatalf("%s placed %v", name, got)
	}
	return id
}

func (f *staleRootFixture) placed(objectID string) []string {
	f.t.Helper()
	var out []string
	if err := eachRow(context.Background(), f.store.db, `SELECT store_id||':'||root FROM object_placements WHERE object_id=$1 AND state='fetching' ORDER BY store_id`, []any{objectID}, func(rows *sql.Rows) error {
		var s string
		if err := rows.Scan(&s); err != nil {
			return err
		}
		out = append(out, s)
		return nil
	}); err != nil {
		f.t.Fatal(err)
	}
	return out
}

func (f *staleRootFixture) orders() map[string]string {
	f.t.Helper()
	orders, err := f.store.FetchesToMake(context.Background(), "exec2")
	if err != nil {
		f.t.Fatal(err)
	}
	out := map[string]string{}
	for _, o := range orders {
		out[o.ObjectID] = o.Root
	}
	return out
}

func TestAFetchWaitingOnTheOnlyStoreOfANodeHoldsItsMoveNoMoreAndIsMadeAtTheNewRootAfterIt(t *testing.T) {
	f, a := newStaleRootFixture(t)
	ctx := context.Background()
	first := f.fetching("first")
	if _, err := f.store.testExec(`UPDATE object_placements SET source_store_id='a-only',source_root='/srv/kairo-store',source_node_id='node2' WHERE object_id=$1`, first); err != nil {
		t.Fatal(err)
	}
	a.Root, a.Filesystem, a.MovedFrom = "/big/kairo-a", "/big", "/srv/kairo-store"
	if _, err := f.store.ApplyMachines(ctx, f.spec(a), false); err != nil {
		t.Fatal(err)
	}
	if got := f.orders(); got[first] != "" {
		t.Fatalf("a fetch handed out for a store being moved: %v", got)
	}
	if got := f.placed(first); len(got) != 1 || got[0] != "a-only:/big/kairo-a" {
		t.Fatalf("a fetch waiting on a store being moved, with no other store on the node: %v", got)
	}
	stores, err := f.store.NodeStores(ctx, "node2")
	if err != nil || len(stores) != 1 || stores[0].MoveWait != "" {
		t.Fatalf("the move waits for a fetch that cannot be made before it: %+v %v", stores, err)
	}
	free, total := int64(data.MinFetchHeadroom+1<<30), int64(data.MinFetchHeadroom+1<<31)
	if err := f.store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "a-only", ExecutorID: "exec2", Root: "/big/kairo-a", MovedFrom: "/srv/kairo-store", Usable: true, FreeBytes: &free, TotalBytes: &total}); err != nil {
		t.Fatal(err)
	}
	if got := f.orders(); got[first] != "/big/kairo-a" {
		t.Fatalf("a fetch held through a move is not made at the new root after it: %v", got)
	}
}

func TestAFetchWaitingForARootItsStoreNoLongerHasIsMadeAtTheNewRoot(t *testing.T) {
	f, a := newStaleRootFixture(t)
	ctx := context.Background()
	first := f.fetching("first")
	a.Root, a.Filesystem = "/big/kairo-a", "/big"
	if _, err := f.store.ApplyMachines(ctx, f.spec(a), false); err != nil {
		t.Fatal(err)
	}
	if got := f.orders(); got[first] != "/big/kairo-a" {
		t.Fatalf("a fetch waiting for the root its store had before is not made at the new one: %v (placed %v)", got, f.placed(first))
	}
}

func TestAFetchHeldOnAStoreBeingMovedIsDroppedWhenTheObjectIsOrderedOnAnotherStore(t *testing.T) {
	f, a := newStaleRootFixture(t)
	ctx := context.Background()
	first := f.fetching("first")
	a.Root, a.Filesystem, a.MovedFrom = "/big/kairo-a", "/big", "/srv/kairo-store"
	if _, err := f.store.ApplyMachines(ctx, f.spec(a), false); err != nil {
		t.Fatal(err)
	}
	f.orders()
	b := machine.Store{ID: "b-new", Class: machine.StoreVolatile, Node: "node2", Root: "/big/kairo-b", Filesystem: "/big"}
	if _, err := f.store.ApplyMachines(ctx, f.spec(a, b), false); err != nil {
		t.Fatal(err)
	}
	if fetched, err := f.store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{first}}); err != nil || len(fetched) != 1 || !fetched[0].Ordered {
		t.Fatalf("an object held on a store being moved is not ordered on another: %+v %v", fetched, err)
	}
	if got := f.placed(first); len(got) != 1 || got[0] != "b-new:/big/kairo-b" {
		t.Fatalf("an object is to be brought twice to one node: %v", got)
	}
}

func TestAFetchWhoseRootIsSpelledApartFromItsStoresIsMadeAtTheStoresRoot(t *testing.T) {
	f, _ := newStaleRootFixture(t)
	first := f.fetching("first")
	if _, err := f.store.testExec(`UPDATE object_placements SET root='/srv/kairo-store/',path=$2 WHERE object_id=$1`, first, "/srv/kairo-store//inputs/"+first); err != nil {
		t.Fatal(err)
	}
	if got := f.orders(); got[first] != "/srv/kairo-store" {
		t.Fatalf("a fetch whose root is spelled apart from its store's is never handed out: %v (placed %v)", got, f.placed(first))
	}
}

func TestAFetchAtTheOldRootOfAStoreBeingMovedIsDroppedOnlyWhenItsAgentAsksAgain(t *testing.T) {
	f, a := newStaleRootFixture(t)
	ctx := context.Background()
	first := f.fetching("first")
	a.Root, a.Filesystem, a.MovedFrom = "/big/kairo-a", "/big", "/srv/kairo-store"
	b := machine.Store{ID: "b-new", Class: machine.StoreVolatile, Node: "node2", Root: "/big/kairo-b", Filesystem: "/big"}
	if _, err := f.store.ApplyMachines(ctx, f.spec(a, b), false); err != nil {
		t.Fatal(err)
	}
	if fetched, err := f.store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{first}}); err != nil || len(fetched) != 1 || !fetched[0].Ordered {
		t.Fatalf("an object on a store being moved is not ordered on another: %+v %v", fetched, err)
	}
	if got := f.placed(first); len(got) != 2 || got[0] != "a-only:/srv/kairo-store" {
		t.Fatalf("a fetch its agent may be making at the old root was dropped before the agent asked again: %v", got)
	}
	f.orders()
	if got := f.placed(first); len(got) != 1 || got[0] != "b-new:/big/kairo-b" {
		t.Fatalf("a fetch at the old root of a store being moved stays once its agent asked again: %v", got)
	}
}
