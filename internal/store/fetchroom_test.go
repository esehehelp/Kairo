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

type fetchRoomFixture struct {
	store     *Store
	packed    func(path, name string) string
	observe   func(room int64)
	fetch     func(id string) bool
	placement func(id string) string
}

const fetchRoomLeave = int64(2 << 30)

func newFetchRoomFixture(t *testing.T) fetchRoomFixture {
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
	const leave = fetchRoomLeave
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
	return fetchRoomFixture{store, packed, observe, fetch, placement}
}

func TestAFetchTheStoreCannotHoldIsNotOrderedNorEvictedFor(t *testing.T) {
	f := newFetchRoomFixture(t)
	store, packed, observe, fetch, placement := f.store, f.packed, f.observe, f.fetch, f.placement
	ctx := context.Background()
	const leave = fetchRoomLeave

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
	evictions, err := store.EvictionsToMake(ctx, "exec2", nil)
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

func TestARefusedFetchIsDroppedWhenAllTheStoreCouldEvictIsPinned(t *testing.T) {
	f := newFetchRoomFixture(t)
	ctx := context.Background()
	f.observe(5000)
	first := f.packed("D:/data/first", "first")
	if !f.fetch(first) {
		t.Fatal("first not ordered")
	}
	if err := f.store.RecordFetch(ctx, data.FetchMade{ObjectID: first, StoreID: "a-small", ExecutorID: "exec2", Path: "/srv/kairo-store/inputs/" + first, Bytes: 200}); err != nil {
		t.Fatal(err)
	}
	second := f.packed("D:/data/second", "second")
	if !f.fetch(second) || f.placement(second) != "fetching" {
		t.Fatalf("second not ordered: %q", f.placement(second))
	}
	f.observe(800)
	refused := data.FetchRefused{ObjectID: second, StoreID: "a-small", ExecutorID: "exec2", FreeBytes: fetchRoomLeave + 800, NeedBytes: 900, LeaveBytes: fetchRoomLeave}
	if err := f.store.RefuseFetch(ctx, refused); err != nil {
		t.Fatal(err)
	}
	if f.placement(second) != "fetching" {
		t.Fatalf("a refused fetch the store can hold by evicting first was dropped: %q", f.placement(second))
	}
	if _, err := f.store.testExec(`UPDATE orchestration_tasks SET state='pending',execution_template_json=jsonb_set(execution_template_json::jsonb,'{inputs}',$1::jsonb)::text WHERE name='noop'`,
		`[{"name":"in","object":"`+first+`"}]`); err != nil {
		t.Fatal(err)
	}
	if why, err := data.PinnedSourceOnNodeTx(ctx, f.store.db, first, "node2"); err != nil || why == "" {
		t.Fatalf("first is not pinned: %q %v", why, err)
	}
	if err := f.store.RefuseFetch(ctx, refused); err != nil {
		t.Fatal(err)
	}
	if f.placement(second) != "" || f.placement(first) != "ready" {
		t.Fatalf("with only a pinned input to evict: second %q, first %q", f.placement(second), f.placement(first))
	}
	var evictable int64
	if err := f.store.db.QueryRowContext(ctx, `SELECT (payload_json::jsonb->>'evictable')::bigint FROM coordination_events WHERE event_type='fetch_dropped' AND aggregate_id=$1`, second).Scan(&evictable); err != nil || evictable != 0 {
		t.Fatalf("dropped counting %d evictable %v", evictable, err)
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
			"roomy": {StoreID: "r", Free: 20000, Known: true},
		},
	}
	for node, want := range map[string]bool{"home": true, "near": true, "small": false, "blind": false, "storeless": false} {
		if got, why := inputsFit(c, node); got != want || got != (why == "") {
			t.Errorf("%s: %v %q, want %v", node, got, why, want)
		}
	}
	if got, why := inputsFitWith(c, "near", 1); got || !strings.Contains(why, "near cannot hold its inputs and its run's output directory: 1001 bytes to bring") {
		t.Errorf("near with a checkpoint to bring as well: %v %q", got, why)
	}
	if got, _ := inputsFitWith(c, "roomy", 9000); !got {
		t.Error("roomy holds its inputs and a 9000 byte checkpoint")
	}
	if got, _ := inputsFitWith(c, "roomy", 9001); got {
		t.Error("roomy holds its inputs and a 9001 byte checkpoint")
	}
	c.inputRefusals = map[string]map[string]string{"obj_big": {"near": "a fetch of it to n was refused"}}
	c.inputCosts[0].ObjectID, c.inputCosts[0].Name = "obj_big", "model"
	if got, why := inputsFit(c, "near"); got || !strings.Contains(why, "input model: a fetch of it to n was refused") {
		t.Errorf("near after a refused fetch: %v %q", got, why)
	}
	c.inputRooms = nil
	if got, _ := inputsFit(c, "small"); !got {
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
	unavailable := func(name string) nodeEstimate {
		return nodeEstimate{Node: name, Unavailable: "owner_use"}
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
		{"home unavailable since, replanned a minute ago, b starts now", []nodeEstimate{unavailable("home"), known("b", 0)}, now.Add(-time.Minute), "b"},
		{"home unavailable since, replanned a minute ago, b starts in 3h", []nodeEstimate{unavailable("home"), known("b", 3*time.Hour)}, now.Add(-time.Minute), ""},
		{"home's GPU observation stale, replanned a minute ago", []nodeEstimate{{Node: "home", Unavailable: "stale_observation"}, known("b", 0)}, now.Add(-time.Minute), ""},
		{"home's RAM unknown, replanned a minute ago", []nodeEstimate{{Node: "home", Unavailable: "ram_unknown"}, known("b", 0)}, now.Add(-time.Minute), ""},
		{"no node can", nil, time.Time{}, ""},
	} {
		got, ok := inputsMove(c.nodes, "home", now, c.replaned, 0)
		if ok != (c.want != "") || ok && got != c.want {
			t.Errorf("%s: %q %v, want %q", c.name, got, ok, c.want)
		}
	}
}

func TestARequestNoNodeCanEverHoldSaysSo(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.node("b", 2, 16000, 64, 500)
	huge := planSpec("huge", "p1", 0)
	c.ranHolding(huge, 60*gib)
	c.observe("gpu-GPU-b-1", 12*gib, 12*gib)
	waitFor := func(spec ExecutionSpec) AdmissionWait {
		t.Helper()
		id := c.submit(spec).ID
		for _, e := range []string{"exec-a", "exec-b"} {
			if r := c.reserve(e); r != nil {
				t.Fatalf("%s reserved on %s", r.Execution.ClientRequestID, e)
			}
		}
		return c.wait(id)
	}
	big := planSpec("big", "p1", 1)
	big.Exclusive[0].MinTotalMemoryBytes = 30 * gib
	w := waitFor(big)
	for _, want := range []string{"no node can ever hold it, even with all its work gone", "a: 1 GPU(s) of >= 30.0 GiB needed, 0 usable", "b: 1 GPU(s) of >= 30.0 GiB needed, 0 usable", "the largest GPU is 24.0 GiB (a, b)"} {
		if w.Reason != "insufficient_gpu" || !strings.Contains(w.Message, want) {
			t.Fatalf("wait %+v lacks %q", w, want)
		}
	}
	pair := planSpec("pair", "p1", 2)
	pair.Exclusive[0].MinTotalMemoryBytes = 20 * gib
	if w := waitFor(pair); w.Reason != "insufficient_gpu" || !strings.Contains(w.Message, "no node can ever hold it") || !strings.Contains(w.Message, "b: 2 GPU(s) of >= 20.0 GiB needed, 1 usable") {
		t.Fatalf("two GPUs of 20 GiB: %+v", w)
	}
	if w := waitFor(huge); w.Reason != "insufficient_ram" || !strings.Contains(w.Message, "no node can ever hold it") || !strings.Contains(w.Message, "75.5 GiB ram needed") {
		t.Fatalf("ram wait %+v", w)
	}
	pinned := planSpec("pinned", "p1", 1)
	pinned.Exclusive[0].MinTotalMemoryBytes = 30 * gib
	pinned.ExecutorSelector = json.RawMessage(`{"labels":{"pool":"all"},"node":"a"}`)
	if w := waitFor(pinned); strings.Contains(w.Message, "no node can") || !strings.Contains(w.Message, "a: 1 GPU(s) of >= 30.0 GiB needed") {
		t.Fatalf("a request pinned to a node: %+v", w)
	}
	may, err := c.mayHold(big)
	if err != nil || may["a"] || may["b"] {
		t.Fatalf("may hold a 30 GiB GPU request: %v %v", may, err)
	}
	mid := planSpec("mid", "p1", 1)
	mid.Exclusive[0].MinTotalMemoryBytes = 20 * gib
	if may, err = c.mayHold(mid); err != nil || !may["a"] || !may["b"] {
		t.Fatalf("may hold a 20 GiB GPU request: %v %v", may, err)
	}
	two := planSpec("two", "p1", 2)
	two.Exclusive[0].MinTotalMemoryBytes = 20 * gib
	if may, err = c.mayHold(two); err != nil || may["a"] || may["b"] {
		t.Fatalf("may hold two 20 GiB GPUs: %v %v", may, err)
	}
}

func TestAnExecutionIsPinnedToAnInputsNodeThatCanHoldIt(t *testing.T) {
	yes := map[string]bool{"a": true, "b": true, "c": true}
	for _, c := range []struct {
		name           string
		best, matching []string
		may            map[string]bool
		want           string
	}{
		{"the first inputs' node", []string{"a", "b"}, []string{"a", "b", "c"}, map[string]bool{"a": true, "b": true}, "a"},
		{"the first inputs' node that can", []string{"a", "b"}, []string{"a", "b", "c"}, map[string]bool{"a": false, "b": true}, "b"},
		{"no inputs' node can: the first that can", []string{"a"}, []string{"a", "b", "c"}, map[string]bool{"a": false, "b": false, "c": true}, "c"},
		{"none can: the inputs' node", []string{"b"}, []string{"a", "b"}, map[string]bool{"a": false, "b": false}, "b"},
		{"an inputs' node the selector leaves out", []string{"x", "b"}, []string{"a", "b"}, yes, "b"},
		{"unknown nodes may", []string{"a"}, []string{"a"}, nil, "a"},
		{"no executor matches", []string{"a", "b"}, nil, map[string]bool{"a": false}, "b"},
	} {
		match := map[string]bool{}
		for _, n := range c.matching {
			match[n] = true
		}
		if got := pinChoice(c.best, c.matching, match, c.may); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

func TestANodeWhoseStoreCannotTakeTheInputIsNotWhereItIsBrought(t *testing.T) {
	c := &planCandidate{
		inputCosts: []data.InputCost{{Nodes: map[string]bool{"windows-host-1": true}, Bytes: 113_700_000_000, Bring: 227_400_000_000, Movable: true, ObjectID: "obj_42b2", Name: "model"}},
		inputRooms: map[string]data.StoreRoom{"pve0": {StoreID: "pve0-volatile", Free: 127_383_024_308, Evictable: 73_430_920_281, Known: true}},
	}
	if fits, why := inputsFit(c, "pve0"); fits || !strings.Contains(why, "pve0 cannot hold its inputs: 227400000000 bytes to bring") || !strings.Contains(why, "73430920281 it could evict") {
		t.Fatalf("pve0: %v %q", fits, why)
	}
	if fits, _ := inputsFit(c, "windows-host-1"); !fits {
		t.Fatal("the node the input is on does not take it")
	}
	if to, ok := inputsMove([]nodeEstimate{{Node: "windows-host-1"}}, "pve0", time.Now(), time.Now().Add(-time.Minute), time.Minute); !ok || to != "windows-host-1" {
		t.Fatalf("not moved to where the input is: %q %v", to, ok)
	}
}

func TestAWaitSaysWhichCopyOfAnInputMadeAgainIsRead(t *testing.T) {
	c := &planCandidate{executionCandidate: executionCandidate{selectorJSON: `{"node":"windows-host-1"}`},
		inputCosts: []data.InputCost{
			{Name: "weights", Copies: []data.InputCopy{{Node: "pve0", Object: "obj_22cf"}, {Node: "windows-host-1", Object: "obj_32ee"}}},
			{Name: "tokens", Copies: []data.InputCopy{{Node: "windows-host-1", Object: "obj_tok"}}},
		}}
	if got, want := copiesNote(c), "; input weights is read on windows-host-1 from obj_32ee (the same files are also obj_22cf on pve0)"; got != want {
		t.Fatalf("%q, want %q", got, want)
	}
}

func (c *planCluster) mayHold(spec ExecutionSpec) (map[string]bool, error) {
	c.t.Helper()
	tx, err := c.store.db.BeginTx(c.ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	declared, err := data.DeclaredStores(c.ctx, tx)
	if err != nil {
		return nil, err
	}
	return nodesThatMayHoldTx(c.ctx, tx, "", declared, &spec)
}

func TestAnInputsNodeIsNotPinnedWhereThePlannerCouldNeverPlaceIt(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.node("b", 0, 16000, 8, 500)
	c.node("q", 0, 16000, 64, 500)
	c.node("e", 0, 16000, 64, 500)
	if _, err := c.store.QuarantineNode(c.ctx, "q", "operator", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`INSERT INTO node_alerts(node_id,kind,subject,detail_json,since) VALUES('e',$1,'exec-e','{"problem":"wslc does not answer"}',$2)`, AlertContainerEngine, now()); err != nil {
		t.Fatal(err)
	}
	may, err := c.mayHold(planSpec("work", "p1", 0))
	if err != nil {
		t.Fatal(err)
	}
	if !may["a"] || !may["b"] || may["q"] || may["e"] {
		t.Fatalf("may hold: %v (a and b fit; q is quarantined; e's engine fails)", may)
	}
	if got := pinChoice([]string{"q", "e", "a", "b"}, nil, nil, may); got != "a" {
		t.Fatalf("pinned to %s", got)
	}
}

func TestAnInputBeingFetchedToANodeIsNotCountedTwiceAgainstItsRoom(t *testing.T) {
	c := &planCandidate{
		inputCosts: []data.InputCost{{Nodes: map[string]bool{"windows-host-1": true}, Fetching: map[string]bool{"pve0": true}, Bytes: 30_000_000_000, Bring: 30_000_000_000, Movable: true, ObjectID: "obj_w", Name: "weights"}},
		inputRooms: map[string]data.StoreRoom{
			"pve0": {StoreID: "pve0-volatile", Free: 20_000_000_000, Known: true},
			"far":  {StoreID: "far-volatile", Free: 20_000_000_000, Known: true},
		},
	}
	if fits, why := inputsFit(c, "pve0"); !fits {
		t.Fatalf("the node its input is being brought to, its room already less that input: %q", why)
	}
	if fits, _ := inputsFit(c, "far"); fits {
		t.Fatal("a node it is not brought to, with less room than it needs")
	}
	c.inputRefusals = map[string]map[string]string{"obj_w": {"pve0": "a fetch of it to pve0-volatile was refused"}}
	if fits, why := inputsFit(c, "pve0"); fits || !strings.Contains(why, "was refused") {
		t.Fatalf("a node that refused it while it is brought there: %v %q", fits, why)
	}
}

func TestAnInputCostSaysWhereItIsBeingFetched(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	addTestDisk(t, store, "node", "D:")
	if err := store.UpsertNode(ctx, Node{ID: "far", Name: "far", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "far-exec", NodeID: "far", Kind: "linux", Attributes: json.RawMessage(`{"pack_addr":"10.0.0.2:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "far", "/")
	declareTestStore(t, store,
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "far-v", Class: machine.StoreVolatile, Node: "far", Root: "/far", Filesystem: "/"},
	)
	scopes, err := store.EnsureScopePath(ctx, ScopePath{Project: "p"})
	if err != nil {
		t.Fatal(err)
	}
	insertPacked(t, store, "obj_in", "executor", "d-scratch", "D:/kairo", strings.Repeat("ab", 32))
	if _, err := store.testExec(`UPDATE data_objects SET project_scope_id=$1,lifecycle='durable' WHERE id='obj_in'`, scopes.Project.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at)
		VALUES('obj_in','far-v','far-exec','/far','/far/inputs/obj_in','fetching',0,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	declared, err := data.DeclaredStores(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	costs, chosen, err := data.InputCostsTx(ctx, store.db, declared, scopes.Project.ID, `[{"name":"MODEL","object":"obj_in"}]`)
	if err != nil || !chosen || len(costs) != 1 {
		t.Fatalf("costs %+v %v %v", costs, chosen, err)
	}
	if !costs[0].Fetching["far"] || costs[0].Fetching["node"] || len(costs[0].Fetching) != 1 {
		t.Fatalf("being fetched to %v (on %v)", costs[0].Fetching, costs[0].Nodes)
	}
}
