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
	"kairo/internal/store/selectors"
)

func inputsFixture(t *testing.T) *Store {
	t.Helper()
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{"environment":"wsl2","maker":"yes","pack_addr":"192.0.2.1:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertNode(ctx, Node{ID: "node2", Name: "node2", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "exec2", NodeID: "node2", Kind: "local", Attributes: json.RawMessage(`{"environment":"wsl2","pack_addr":"192.0.2.2:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "node", "D:")
	addTestDisk(t, store, "node2", "/")
	applyInputsMachines(t, store, false)
	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "chain"
[[tasks]]
name = "make"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "make.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2", maker = "yes" }
[[tasks]]
name = "train"
queue = "q"
depends_on = ["make"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "train.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
[[tasks.execution.inputs]]
name = "corpus"
task = "make"
[[tasks]]
name = "train2"
queue = "q"
depends_on = ["make"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "train.py", "--other"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
[[tasks.execution.inputs]]
name = "corpus"
task = "make"
`)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	return store
}

func applyInputsMachines(t *testing.T, store *Store, node2GPU bool) {
	t.Helper()
	spec := storesSpec(
		machine.Store{ID: "a-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "b-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Root: "D:/kairo-durable", Filesystem: "D:"},
	)
	node2 := machine.Node{ID: "node2"}
	if node2GPU {
		node2.GPUs = []string{"GPU-1"}
	}
	spec.Nodes = append(spec.Nodes, node2)
	if _, err := store.ApplyMachines(context.Background(), spec, false); err != nil {
		t.Fatal(err)
	}
	{
		total, free := int64(1<<40), int64(1<<39)
		if err := store.RecordStoreObservation(context.Background(), data.StoreObservation{StoreID: "b-scratch", ExecutorID: "exec2", Root: "/srv/kairo-store", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
}

func madeInputOnNode(t *testing.T, store *Store) string {
	t.Helper()
	ctx := context.Background()
	make := reserveOn(t, store, "executor")
	if make == nil {
		t.Fatal("make not placed on node")
	}
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: make.Attempt.ID, LeaseID: make.Lease.ID, Epoch: make.Lease.CoordinationEpoch, RunID: make.RunID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + make.RunID}); err != nil {
		t.Fatal(err)
	}
	hog := schedulerExecutionSpec("hog")
	hog.Scope = ScopePath{Project: "hogs", Queue: "q", Task: "hog"}
	hogExecution, _, err := store.SubmitExecution(ctx, hog)
	if err != nil {
		t.Fatal(err)
	}
	if held := reserveOn(t, store, "executor"); held == nil || held.Execution.ID != hogExecution.ID {
		t.Fatalf("hog not placed on node: %+v", held)
	}
	epoch := make.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, make.Attempt.ID, make.Lease.ID, epoch, make.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordTerminal(ctx, make.Attempt.ID, make.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeQuiescence(ctx, make.Attempt.ID, make.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE attempts SET started_at=to_char((exited_at::timestamptz - interval '3 hours') AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') WHERE id=$1`, make.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	store.runs.invalidate()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	orders, err := store.PacksToMake(ctx, "executor")
	if err != nil || len(orders) != 1 || orders[0].SourceID != make.RunID {
		t.Fatalf("pack orders %+v %v", orders, err)
	}
	objectID := orders[0].ObjectID
	sha := strings.Repeat("ab", 32)
	if err := store.RecordPack(ctx, data.PackMade{ObjectID: objectID, ExecutorID: "executor", PackPath: "D:/kairo/packs/" + objectID + ".tar.zst",
		ManifestPath: "D:/kairo/packs/" + objectID + ".tar.zst.files.tsv", PackBytes: 100, ContentBytes: 900, Files: 3, PackSHA256: sha, ManifestSHA256: sha}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,path,manifest_path,created_at,updated_at,verified_at)
		VALUES($1,'e-durable','executor','D:/kairo-durable','202611','verified','D:/kairo-durable/objects/202611/x.tar.zst','D:/kairo-durable/objects/202611/x.tar.zst.files.tsv',$2,$2,$2)`, objectID, now()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.ReconcileProjectTasks(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return objectID
}

func TestAnExecutionPinnedForItsInputsLeavesANodeWithNoLiveExecutor(t *testing.T) {
	store := inputsFixture(t)
	ctx := context.Background()
	madeInputOnNode(t, store)
	if _, err := store.testExec(`UPDATE executors SET enabled=FALSE WHERE id='executor'`); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertProvider(ctx, "gpu-provider-2", "node2", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node2", ProviderID: "gpu-provider-2", Kind: "gpu", StableIdentity: "GPU-1", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	applyInputsMachines(t, store, true)
	observeGPU(t, store, "gpu-1")
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched on node2 before its input is there: %s", got.Execution.ID)
	}
	moved := 0
	err := eachRow(ctx, store.db, `SELECT e.id,e.executor_selector_json FROM execution_requests e JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id WHERE t.name IN('train','train2')`, nil, func(rows *sql.Rows) error {
		var id, selector string
		if err := rows.Scan(&id, &selector); err != nil {
			return err
		}
		if selectors.Node(selector) == "node2" {
			moved++
		} else if reason, detail := waitOf(t, store, id); reason == "no_executor" {
			t.Errorf("%s left on node, which has no live executor: %s %s", id, reason, detail)
		}
		return nil
	})
	if err != nil || moved == 0 {
		t.Fatalf("no training planned again off node: %d %v", moved, err)
	}
}

func TestAnExecutionPinnedForItsInputsStaysOnANodeUnheardForAMoment(t *testing.T) {
	store := inputsFixture(t)
	ctx := context.Background()
	madeInputOnNode(t, store)
	unheard := func(ago time.Duration) {
		t.Helper()
		if _, err := store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE id='executor'`, time.Now().UTC().Add(-ago).Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.UpsertProvider(ctx, "gpu-provider-2", "node2", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node2", ProviderID: "gpu-provider-2", Kind: "gpu", StableIdentity: "GPU-1", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	applyInputsMachines(t, store, true)
	observeGPU(t, store, "gpu-1")
	trainings := func() map[string]string {
		t.Helper()
		out := map[string]string{}
		err := eachRow(ctx, store.db, `SELECT e.id,e.executor_selector_json FROM execution_requests e JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id WHERE t.name IN('train','train2')`, nil, func(rows *sql.Rows) error {
			var id, selector string
			if err := rows.Scan(&id, &selector); err != nil {
				return err
			}
			out[id] = selectors.Node(selector)
			return nil
		})
		if err != nil || len(out) == 0 {
			t.Fatalf("trainings %v %v", out, err)
		}
		return out
	}
	unheard(2 * time.Minute)
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched on node2: %s", got.Execution.ID)
	}
	for id, node := range trainings() {
		if node != "node" {
			t.Fatalf("%s planned again onto %s while node was unheard from for 2 min", id, node)
		}
		if reason, detail := waitOf(t, store, id); reason != "no_executor" || !strings.Contains(detail, "node was last heard from") {
			t.Fatalf("wait %s %s", reason, detail)
		}
	}
	unheard(11 * time.Minute)
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched on node2 before its input is there: %s", got.Execution.ID)
	}
	moved := 0
	for _, node := range trainings() {
		if node == "node2" {
			moved++
		}
	}
	if moved == 0 {
		t.Fatalf("nothing planned again off node unheard from for 11 min: %v", trainings())
	}
}

func TestAnExecutionPinnedForItsInputsLeavesAtOnceWhenOnlyAnExecutorItCannotUseWasHeardFromLately(t *testing.T) {
	store := inputsFixture(t)
	ctx := context.Background()
	madeInputOnNode(t, store)
	if err := store.UpsertExecutor(ctx, Executor{ID: "host-exec", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{"environment":"host"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE executors SET last_seen_at=$1 WHERE id='host-exec'`, time.Now().UTC().Add(-2*time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE executors SET enabled=FALSE WHERE id='executor'`); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertProvider(ctx, "gpu-provider-2", "node2", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node2", ProviderID: "gpu-provider-2", Kind: "gpu", StableIdentity: "GPU-1", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	applyInputsMachines(t, store, true)
	observeGPU(t, store, "gpu-1")
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched on node2 before its input is there: %s", got.Execution.ID)
	}
	moved := 0
	err := eachRow(ctx, store.db, `SELECT e.executor_selector_json FROM execution_requests e JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id WHERE t.name IN('train','train2')`, nil, func(rows *sql.Rows) error {
		var selector string
		if err := rows.Scan(&selector); err != nil {
			return err
		}
		if selectors.Node(selector) == "node2" {
			moved++
		}
		return nil
	})
	if err != nil || moved == 0 {
		t.Fatalf("kept on node for host-exec, which it cannot use: %d moved %v", moved, err)
	}
}

func TestAnExecutionPlannedWhereItsInputsAreGoesWhereItEndsSooner(t *testing.T) {
	store := inputsFixture(t)
	ctx := context.Background()
	objectID := madeInputOnNode(t, store)
	lifecycle := "durable"
	nodes := func() map[string]string {
		t.Helper()
		out := map[string]string{}
		err := eachRow(ctx, store.db, `SELECT e.id,e.executor_selector_json,e.node_from_inputs FROM execution_requests e JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id WHERE t.name IN('train','train2')`, nil, func(rows *sql.Rows) error {
			var id, selector string
			var fromInputs bool
			if err := rows.Scan(&id, &selector, &fromInputs); err != nil {
				return err
			}
			if !fromInputs {
				t.Fatalf("%s not marked as planned from its inputs", id)
			}
			out[id] = selectors.Node(selector)
			return nil
		})
		if err != nil || len(out) != 2 {
			t.Fatalf("trainings %v %v", out, err)
		}
		return out
	}
	for id, node := range nodes() {
		if node != "node" {
			t.Fatalf("%s planned onto %q, not where its input is", id, node)
		}
	}
	if got := reserveOn(t, store, "executor"); got != nil {
		t.Fatalf("placed on node, whose GPU hog holds: %s", got.Execution.ID)
	}
	for id := range nodes() {
		reason, detail := waitOf(t, store, id)
		if reason == "replanned" {
			t.Fatal("moved with nowhere else to go")
		}
		if !strings.Contains(detail, "on node for its inputs: other nodes are weighed by when it would end there at every pass") {
			t.Fatalf("wait %s %s", reason, detail)
		}
	}

	if err := store.UpsertProvider(ctx, "gpu-provider-2", "node2", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node2", ProviderID: "gpu-provider-2", Kind: "gpu", StableIdentity: "GPU-1", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	applyInputsMachines(t, store, true)
	observeGPU(t, store, "gpu-1")
	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched on node2 before its input is there: %s", got.Execution.ID)
	}
	var train, stays string
	for id, node := range nodes() {
		switch node {
		case "node2":
			if train != "" {
				t.Fatal("both trainings planned again onto node2's one GPU")
			}
			train = id
		default:
			stays = id
		}
	}
	if train == "" || stays == "" {
		t.Fatalf("not one training planned again onto node2: %v", nodes())
	}
	if reason, detail := waitOf(t, store, train); reason != "replanned" || !strings.Contains(detail, "from node onto node2") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	var estimate string
	if err := store.db.QueryRow(`SELECT payload_json FROM coordination_events WHERE event_type='execution_replanned' AND aggregate_id=$1`, train).Scan(&estimate); err != nil || !strings.Contains(estimate, `"to":"node2"`) || !strings.Contains(estimate, `"from":"node"`) {
		t.Fatalf("event %s %v", estimate, err)
	}

	if got := reserveOn(t, store, "exec2"); got != nil {
		t.Fatalf("launched on node2 before its input is there: %s", got.Execution.ID)
	}
	if reason, detail := waitOf(t, store, train); reason != "inputs_not_ready" || !strings.Contains(detail, "node2") {
		t.Fatalf("wait after the move %s %s", reason, detail)
	}
	if now := nodes(); now[train] != "node2" || now[stays] != "node" {
		t.Fatalf("moved again, or the other followed it onto node2's one GPU: %v", now)
	}
	if err := store.OrderInputFetches(ctx); err != nil {
		t.Fatal(err)
	}
	fetches, err := store.FetchesToMake(ctx, "exec2")
	if err != nil || len(fetches) != 1 || fetches[0].ObjectID != objectID || fetches[0].StoreID != "b-scratch" {
		t.Fatalf("its input (%s, %s) not brought to node2: %+v %v", objectID, lifecycle, fetches, err)
	}
}

func TestAnExecutionIsNotTradedBetweenNodesThatCannotStartItForAMoment(t *testing.T) {
	store := inputsFixture(t)
	ctx := context.Background()
	madeInputOnNode(t, store)
	if err := store.UpsertProvider(ctx, "gpu-provider-2", "node2", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node2", ProviderID: "gpu-provider-2", Kind: "gpu", StableIdentity: "GPU-1", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	applyInputsMachines(t, store, true)
	pass := func(stale string) {
		t.Helper()
		for _, gpu := range []string{"gpu-0", "gpu-1"} {
			observeGPU(t, store, gpu)
			if gpu == stale {
				if _, err := store.testExec(`UPDATE resource_observations SET valid_until='2000-01-01T00:00:00Z' WHERE resource_id=$1`, gpu); err != nil {
					t.Fatal(err)
				}
			}
		}
		if got, err := store.ReserveNext(ctx, "exec2"); err != nil || got != nil {
			t.Fatalf("reserved %+v: %v", got, err)
		}
	}
	moves := func() (n int, id, at string) {
		t.Helper()
		if err := store.db.QueryRow(`SELECT COUNT(*),COALESCE(MAX(aggregate_id),'') FROM coordination_events WHERE event_type='execution_replanned'`).Scan(&n, &id); err != nil {
			t.Fatal(err)
		}
		if id != "" {
			var selector string
			if err := store.db.QueryRow(`SELECT executor_selector_json FROM execution_requests WHERE id=$1`, id).Scan(&selector); err != nil {
				t.Fatal(err)
			}
			at = selectors.Node(selector)
		}
		return n, id, at
	}
	pass("")
	n, id, at := moves()
	if n != 1 || at != "node2" {
		t.Fatalf("%d moves, %s on %q, want one onto node2", n, id, at)
	}
	for range 3 {
		for _, stale := range []string{"gpu-1", "gpu-0"} {
			pass(stale)
			if n, _, at := moves(); n != 1 || at != "node2" {
				t.Fatalf("moved %d times, now on %q, with %s's observation out of date for a moment", n, at, stale)
			}
		}
	}
	pass("gpu-1")
	if reason, detail := waitOf(t, store, id); reason != "inputs_not_ready" && reason != "stale_observation" {
		t.Fatalf("wait %s %s", reason, detail)
	}
}

func TestAnExecutionLeavesANodeWhoseGPUStrongPersistentWorkKeeps(t *testing.T) {
	store := inputsFixture(t)
	ctx := context.Background()
	madeInputOnNode(t, store)
	if err := store.UpsertProvider(ctx, "gpu-provider-2", "node2", "nvidia", nil); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "gpu-1", NodeID: "node2", ProviderID: "gpu-provider-2", Kind: "gpu", StableIdentity: "GPU-1", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	applyInputsMachines(t, store, true)
	observeGPU(t, store, "gpu-0")
	observeGPU(t, store, "gpu-1")
	if _, err := store.testExec(`UPDATE execution_requests SET persistent=TRUE,persistent_strong=TRUE WHERE id IN(SELECT execution_id FROM leases WHERE state<>'released')`); err != nil {
		t.Fatal(err)
	}
	other := schedulerExecutionSpec("hog2")
	other.Scope = ScopePath{Project: "hogs", Queue: "q", Task: "hog2"}
	other.ExecutorSelector = json.RawMessage(`{"node":"node2"}`)
	hog, _, err := store.SubmitExecution(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO leases(id,execution_id,executor_id,coordination_epoch,state,created_at) VALUES('lea_hog2',$1,'exec2',1,'active',$2)`, hog.ID, now()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO lease_items(lease_id,resource_id,kind,quantity) VALUES('lea_hog2','gpu-1','gpu',1)`); err != nil {
		t.Fatal(err)
	}
	if got, err := store.ReserveNext(ctx, "exec2"); err != nil || got != nil {
		t.Fatalf("reserved %+v: %v", got, err)
	}
	var moved int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM coordination_events WHERE event_type='execution_replanned' AND payload_json::jsonb->>'to'='node2'`).Scan(&moved); err != nil || moved == 0 {
		t.Fatalf("%d moved off a node whose GPU strong persistent work keeps: %v", moved, err)
	}
}

func TestAHomeIsWeighedAsUnavailableOnlyWhileWaitingThereCanStartIt(t *testing.T) {
	stamp := time.Now().UTC()
	known := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	model := func(gpus ...planGPU) *planModel {
		m := &planModel{stamp: stamp, gpus: map[string][]planGPU{"a": gpus}, devices: map[string]*planDevice{}, leases: map[string]*planLease{}}
		for _, g := range gpus {
			m.devices[g.device] = &planDevice{}
		}
		return m
	}
	gpu := func(device string, fresh bool) planGPU {
		return planGPU{id: device, nodeID: "a", device: device, fresh: fresh, total: known(12 * gib), free: known(12 * gib)}
	}
	one := func(stale string) gpuDemand {
		return gpuDemand{count: 1, policy: conflictPolicy{External: "wait", Unattributed: "wait", Stale: stale}}
	}
	strong := func(m *planModel, device string) {
		m.leases["lea_server"] = &planLease{id: "lea_server", nodeID: "a", label: "server", persistent: true, persistentStrong: true, devices: []string{device}}
		m.leaseIDs = append(m.leaseIDs, "lea_server")
		m.devices[device].lease = "lea_server"
	}
	for _, c := range []struct {
		name   string
		m      *planModel
		demand planDemand
		want   string
	}{
		{"its GPU's observation out of date", model(gpu("GPU-0", false)), planDemand{gpus: []gpuDemand{one("wait")}}, "stale_observation"},
		{"its GPU's observation out of date, and the work fails on that", model(gpu("GPU-0", false)), planDemand{gpus: []gpuDemand{one("fail")}}, ""},
		{"two requests of one GPU on a node of one, out of date", model(gpu("GPU-0", false)), planDemand{gpus: []gpuDemand{one("wait"), one("wait")}}, ""},
		{"two requests of one GPU on a node of two, out of date", model(gpu("GPU-0", false), gpu("GPU-1", false)), planDemand{gpus: []gpuDemand{one("wait"), one("wait")}}, "stale_observation"},
		{"its only GPU kept by strong persistent work, out of date", func() *planModel { m := model(gpu("GPU-0", false)); strong(m, "GPU-0"); return m }(), planDemand{gpus: []gpuDemand{one("wait")}}, ""},
		{"one of two GPUs kept by strong persistent work, the other out of date", func() *planModel {
			m := model(gpu("GPU-0", false), gpu("GPU-1", false))
			strong(m, "GPU-0")
			return m
		}(), planDemand{gpus: []gpuDemand{one("wait")}}, "stale_observation"},
		{"one of two GPUs kept by strong persistent work and observed now, the other out of date", func() *planModel {
			m := model(gpu("GPU-0", true), gpu("GPU-1", false))
			strong(m, "GPU-0")
			return m
		}(), planDemand{gpus: []gpuDemand{one("wait")}}, "stale_observation"},
		{"its only GPU too small for the memory it needs free once a lease is released", func() *planModel {
			m := model(gpu("GPU-0", false))
			m.leases["lea_run"] = &planLease{id: "lea_run", nodeID: "a", label: "run", devices: []string{"GPU-0"}}
			m.leaseIDs = append(m.leaseIDs, "lea_run")
			m.devices["GPU-0"].lease = "lea_run"
			return m
		}(), planDemand{gpus: []gpuDemand{{count: 1, constraints: gpuConstraints{MinFree: 16 * gib}, policy: conflictPolicy{External: "wait", Unattributed: "wait", Stale: "wait"}}}}, ""},
	} {
		if got := newPlanner(c.m, false).unavailableNow("a", c.demand); got != c.want {
			t.Errorf("%s: unavailable %q, want %q", c.name, got, c.want)
		}
	}
}

func TestWorkIsPinnedForItsInputsOnlyWhereTheyCanAllBeBroughtNow(t *testing.T) {
	store := inputsFixture(t)
	ctx := context.Background()
	total, free := int64(1<<40), int64(1<<39)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	imported, err := store.ImportData(ctx, data.ImportRequest{Project: "chain", Node: "node2", Paths: []string{"/data/base"}, Name: "base"})
	if err != nil || len(imported) != 1 {
		t.Fatalf("import %+v %v", imported, err)
	}
	orders, err := store.PacksToMake(ctx, "exec2")
	if err != nil || len(orders) != 1 {
		t.Fatalf("pack orders %+v %v", orders, err)
	}
	sha := strings.Repeat("ab", 32)
	if err := store.RecordPack(ctx, data.PackMade{ObjectID: orders[0].ObjectID, ExecutorID: "exec2", PackPath: "/srv/kairo-store/packs/" + orders[0].ObjectID + ".tar.zst",
		ManifestPath: "/srv/kairo-store/packs/" + orders[0].ObjectID + ".tar.zst.files.tsv", PackBytes: 100, ContentBytes: 900, Files: 3, PackSHA256: sha, ManifestSHA256: sha}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "chain"
[[tasks]]
name = "make"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "make.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2", maker = "yes" }
[[tasks]]
name = "eval"
queue = "q"
depends_on = ["make"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["python", "eval.py"]
cwd = "/work"
[tasks.execution.executor]
labels = { environment = "wsl2" }
[[tasks.execution.inputs]]
name = "base"
data = "base"
[[tasks.execution.inputs]]
name = "corpus"
task = "make"
`)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	make := reserveOn(t, store, "executor")
	if make == nil {
		t.Fatal("make not placed on node")
	}
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: make.Attempt.ID, LeaseID: make.Lease.ID, Epoch: make.Lease.CoordinationEpoch, RunID: make.RunID,
		StoreID: "a-scratch", ExecutorID: "executor", Root: "D:/kairo", Path: "D:/kairo/outputs/" + make.RunID}); err != nil {
		t.Fatal(err)
	}
	epoch := make.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, make.Attempt.ID, make.Lease.ID, epoch, make.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordTerminal(ctx, make.Attempt.ID, make.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	if err := store.FinalizeQuiescence(ctx, make.Attempt.ID, make.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	store.runs.invalidate()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var selector string
	if err := store.db.QueryRow(`SELECT e.executor_selector_json FROM execution_requests e JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id WHERE t.name='eval'`).Scan(&selector); err != nil {
		t.Fatal(err)
	}
	if got := selectors.Node(selector); got != "node" {
		t.Fatalf("pinned to %q, where make's output, not packed yet, cannot be brought; want node, where it is", got)
	}
}

func TestAGPUIsWeighedForWhatItCouldEverHold(t *testing.T) {
	known := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	gpu := func(device string, total int64) planGPU {
		return planGPU{id: device, nodeID: "a", device: device, fresh: true, total: known(total), free: known(total)}
	}
	model := func(gpus ...planGPU) *planModel {
		m := &planModel{stamp: time.Now().UTC(), gpus: map[string][]planGPU{"a": gpus}, devices: map[string]*planDevice{}, leases: map[string]*planLease{}}
		for _, g := range gpus {
			m.devices[g.device] = &planDevice{}
		}
		return m
	}
	wait := conflictPolicy{External: "wait", Unattributed: "wait", Stale: "wait"}

	m := model(gpu("GPU-0", 24*gib))
	m.leases["lea_run"] = &planLease{id: "lea_run", nodeID: "a", label: "run", devices: []string{"GPU-0"}}
	m.leaseIDs = []string{"lea_run"}
	m.devices["GPU-0"].lease = "lea_run"
	big := planDemand{gpus: []gpuDemand{{count: 1, constraints: gpuConstraints{MinFree: 32 * gib}, policy: wait}}}
	if f := m.fit("a", big, newOverlay(), allFreed); f.ok {
		t.Error("a 24 GiB GPU fits work needing 32 GiB free once its lease is released")
	}
	if why := m.neverHolds("a", big, noneFreed); why == "" {
		t.Error("a 24 GiB GPU may hold work needing 32 GiB free")
	}
}
