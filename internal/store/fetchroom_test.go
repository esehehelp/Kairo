package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestAFetchTheStoreCannotHoldIsNotOrderedNorEvictedFor(t *testing.T) {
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
	const leave = int64(2 << 30)
	spec := storesSpec(
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "a-small", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/", ReserveFreeBytes: leave},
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
	observe := func(room int64) {
		t.Helper()
		free, total := leave+room, int64(20<<30)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "a-small", ExecutorID: "exec2", Root: "/srv/kairo-store", Usable: true, FreeBytes: &free, TotalBytes: &total}); err != nil {
			t.Fatal(err)
		}
	}
	fetch := func(id string) bool {
		t.Helper()
		fetched, err := store.FetchData(ctx, data.FetchRequest{Project: "imp", Node: "node2", Objects: []string{id}})
		if err != nil || len(fetched) != 1 {
			t.Fatalf("fetch %s: %+v %v", id, fetched, err)
		}
		return fetched[0].Ordered
	}
	placement := func(id string) string {
		t.Helper()
		var state string
		if err := store.db.QueryRowContext(ctx, `SELECT COALESCE((SELECT state FROM object_placements WHERE object_id=$1 AND store_id='a-small'),'')`, id).Scan(&state); err != nil {
			t.Fatal(err)
		}
		return state
	}

	observe(500)
	first := packed("D:/data/first", "first")
	if fetch(first) || placement(first) != "" {
		t.Fatalf("a fetch of 1000 bytes ordered onto a store with room for 500: %q", placement(first))
	}
	observe(5000)
	if !fetch(first) || placement(first) != "fetching" {
		t.Fatalf("a fetch the store has room for not ordered: %q", placement(first))
	}
	if err := store.RecordFetch(ctx, data.FetchMade{ObjectID: first, StoreID: "a-small", ExecutorID: "exec2", Path: "/srv/kairo-store/inputs/" + first, Bytes: 200}); err != nil {
		t.Fatal(err)
	}
	second := packed("D:/data/second", "second")
	if !fetch(second) || placement(second) != "fetching" {
		t.Fatalf("second not ordered: %q", placement(second))
	}
	refused := data.FetchRefused{ObjectID: second, StoreID: "a-small", ExecutorID: "exec2", FreeBytes: leave + 5000, NeedBytes: 1000, LeaveBytes: leave}
	if err := store.RefuseFetch(ctx, refused); err != nil {
		t.Fatal(err)
	}
	if placement(second) != "fetching" {
		t.Fatalf("a refused fetch the store can hold was dropped: %q", placement(second))
	}

	observe(100)
	evictions, err := store.EvictionsToMake(ctx, "exec2")
	if err != nil {
		t.Fatal(err)
	}
	if len(evictions) != 0 {
		t.Fatalf("evicted toward a fetch of 1000 bytes the store cannot hold with 100 free and 200 to evict: %+v", evictions)
	}
	if err = store.RefuseFetch(ctx, refused); err != nil {
		t.Fatal(err)
	}
	if placement(second) != "" || placement(first) != "ready" {
		t.Fatalf("after the refusal: second %q, first %q", placement(second), placement(first))
	}
	var reason string
	if err = store.db.QueryRowContext(ctx, `SELECT payload_json::jsonb->>'reason' FROM coordination_events WHERE event_type='fetch_dropped' AND aggregate_id=$1`, second).Scan(&reason); err != nil || !strings.Contains(reason, "cannot hold it") {
		t.Fatalf("fetch_dropped %q %v", reason, err)
	}
}

func TestInputsFitCountsWhatMustBeBrought(t *testing.T) {
	c := &planCandidate{
		inputCosts: []data.InputCost{
			{Nodes: map[string]bool{"home": true}, Bytes: 900, Bring: 1000, Movable: true},
			{Nodes: map[string]bool{"home": true, "near": true}, Bytes: 9000, Bring: 10000, Movable: true},
		},
		inputRooms: map[string]data.StoreRoom{
			"near":  {StoreID: "n", Free: 600, Evictable: 400, Known: true},
			"small": {StoreID: "s", Free: 5000, Evictable: 5000, Known: true},
			"blind": {StoreID: "b"},
		},
	}
	for node, want := range map[string]bool{"home": true, "near": true, "small": false, "blind": true, "storeless": false} {
		if got := inputsFit(c, node); got != want {
			t.Errorf("%s: %v, want %v", node, got, want)
		}
	}
	c.inputRooms = nil
	if !inputsFit(c, "small") {
		t.Fatal("rooms not read: every node fits")
	}
}

func TestAnInputsNodeThatCanNeverHoldTheWorkIsLeft(t *testing.T) {
	now := time.Date(2026, 12, 4, 21, 0, 0, 0, time.UTC)
	unknown := func(name string, transfer float64) nodeEstimate {
		return nodeEstimate{Node: name, TransferSeconds: transfer}
	}
	known := func(name string, start time.Duration) nodeEstimate {
		return nodeEstimate{Node: name, start: now.Add(start), finish: now.Add(start + time.Hour), known: true}
	}
	for _, c := range []struct {
		name     string
		nodes    []nodeEstimate
		replaned time.Time
		want     string
	}{
		{"home cannot hold it, the others' starts unknown", []nodeEstimate{unknown("far", 300), unknown("near", 40)}, time.Time{}, "near"},
		{"home cannot hold it, one start known", []nodeEstimate{unknown("near", 40), known("b", 22*time.Hour)}, time.Time{}, "b"},
		{"home cannot hold it, replanned a minute ago", []nodeEstimate{unknown("near", 40)}, now.Add(-time.Minute), "near"},
		{"home can, nothing known", []nodeEstimate{unknown("home", 0), unknown("near", 40)}, time.Time{}, ""},
		{"home can, replanned a minute ago", []nodeEstimate{unknown("home", 0), known("b", 0)}, now.Add(-time.Minute), ""},
		{"no node can", nil, time.Time{}, ""},
	} {
		got, ok := inputsMove(c.nodes, "home", now, c.replaned)
		if ok != (c.want != "") || ok && got != c.want {
			t.Errorf("%s: %q %v, want %q", c.name, got, ok, c.want)
		}
	}
}
