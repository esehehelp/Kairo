package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/selectors"
)

func TestAStoreNoExecutorServesIsForgotten(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/")
	ctx := context.Background()
	if err := store.UpsertNode(ctx, Node{ID: "pve", Name: "pve", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	pveExecutor := func(enabled bool) {
		t.Helper()
		if err := store.UpsertExecutor(ctx, Executor{ID: "pve-exec", NodeID: "pve", Kind: "linux", Attributes: json.RawMessage(`{}`), Enabled: enabled}); err != nil {
			t.Fatal(err)
		}
	}
	pveExecutor(false)
	declareTestStore(t, store,
		machine.Store{ID: "w-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "/var/kairo", Filesystem: "/"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "executor", Root: "/srv/durable", Filesystem: "/"},
	)
	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "sumire"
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
labels = { environment = "wsl2" }
`)); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	build := authorizeNext(t, store)
	if err := store.RecordRunOutput(ctx, data.RunOutput{AttemptID: build.Attempt.ID, LeaseID: build.Lease.ID, Epoch: build.Lease.CoordinationEpoch, RunID: build.RunID,
		StoreID: "w-scratch", ExecutorID: "executor", Root: "/var/kairo", Path: "/var/kairo/outputs/" + build.RunID}); err != nil {
		t.Fatal(err)
	}
	epoch := build.Lease.CoordinationEpoch
	if err := store.ActivateLaunch(ctx, build.Attempt.ID, build.Lease.ID, epoch, build.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordTerminal(ctx, build.Attempt.ID, build.Lease.ID, epoch, 0, ""); err != nil {
		t.Fatal(err)
	}
	refreshSchedulerGPU(t, store)
	if err := store.FinalizeQuiescence(ctx, build.Attempt.ID, build.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	orders, err := store.PacksToMake(ctx, "executor")
	if err != nil || len(orders) != 1 || !orders[0].Identity {
		t.Fatalf("orders %+v %v", orders, err)
	}
	made := orders[0].ObjectID
	list := "path\tbytes\tsha256\tmtime_ns\nshard-0.bin\t4\t" + strings.Repeat("ab", 32) + "\t1\n"
	sum := sha256.Sum256([]byte(list))
	if err := store.RecordPack(ctx, data.PackMade{ObjectID: made, ExecutorID: "executor", ManifestPath: "/var/kairo/packs/" + made + ".tar.zst.files.tsv",
		ContentBytes: 4, Files: 1, ManifestSHA256: hex.EncodeToString(sum[:]), Identity: true, Manifest: list}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET store_id='pve-store',executor_id='pve-exec',root='/srv/kairo',source_path='/srv/kairo/outputs/'||source_id WHERE id=$1`, made); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE run_outputs SET store_id='pve-store',executor_id='pve-exec',root='/srv/kairo',path='/srv/kairo/outputs/'||run_id WHERE run_id=$1`, build.RunID); err != nil {
		t.Fatal(err)
	}

	sha := strings.Repeat("cd", 32)
	object := func(id, storeID, executorID, root, set string, args ...any) {
		t.Helper()
		insertPacked(t, store, id, executorID, storeID, root, sha)
		if set != "" {
			if _, err := store.testExec(`UPDATE data_objects SET `+set+` WHERE id=$1`, append([]any{id}, args...)...); err != nil {
				t.Fatal(err)
			}
		}
	}
	copied := func(id, storeID, executorID, root string) {
		t.Helper()
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
			VALUES($1,$2,$3,$4,'202612','verified',$5,$5,$5)`, id, storeID, executorID, root, now()); err != nil {
			t.Fatal(err)
		}
	}
	object("obj_packing", "pve-store", "pve-exec", "/srv/kairo", `state='packing',kind='run-snapshot',source_id='run_x~1',source_state='present'`)
	object("obj_kept_copy", "pve-store", "pve-exec", "/srv/kairo", `source_state='kept',source_reason='not deleted: a special file'`)
	copied("obj_kept_copy", "e-durable", "executor", "/srv/durable")
	object("obj_kept_lost", "pve-store", "pve-exec", "/srv/kairo", `source_state='kept',source_reason='not deleted: a special file'`)
	object("obj_snap", "pve-store", "pve-exec", "/srv/kairo", `kind='run-snapshot',source_id='run_y~2',lifecycle='temporal',dropped_at=$2,source_state='kept'`, now())
	object("obj_owner", "pve-store", "pve-exec", "/srv/kairo", `kind='import',source_path='/data/set',source_state='present'`)
	copied("obj_owner", "e-durable", "executor", "/srv/durable")
	object("obj_transfer", "pve-store", "pve-exec", "/srv/kairo", `lifecycle='temporal',transfer_state='packed',source_state='present'`)
	object("obj_gone_copy", "w-scratch", "executor", "/var/kairo", `source_state='deleted'`)
	copied("obj_gone_copy", "pve-store", "pve-exec", "/srv/kairo")
	object("obj_source_here", "w-scratch", "executor", "/var/kairo", `source_state='kept',source_reason='not deleted: waits for its copy'`)
	copied("obj_source_here", "pve-store", "pve-exec", "/srv/kairo")
	t0 := now()
	for _, p := range []struct{ store, executor, root, state, from string }{
		{"pve-store", "pve-exec", "/srv/kairo", "ready", ""},
		{"w-scratch", "executor", "/var/kairo", "fetching", "pve-store"},
	} {
		if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,source_store_id,created_at,updated_at) VALUES('obj_kept_copy',$1,$2,$3,$3||'/inputs/obj_kept_copy',$4,4,NULLIF($5,''),$6,$6)`,
			p.store, p.executor, p.root, p.state, p.from, t0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at) VALUES('obj_owner','w-scratch','executor','/var/kairo','/var/kairo/inputs/obj_owner','ready',4,$1,$1)`, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO raw_placements(store_id,root,sha256,executor_id,bytes,state,created_at,last_used_at) VALUES('pve-store','/srv/kairo',$1,'pve-exec',4,'ready',$2,$2)`, sha, t0); err != nil {
		t.Fatal(err)
	}

	declared, err := data.DeclaredStores(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	reader := schedulerExecutionSpec("reader")
	reader.Scope.Project = "sumire"
	reader.Exclusive, reader.Checkpointable, reader.Preemptible = []ExclusiveRequest{}, false, false
	byID := datainput.Input{Name: "data", Object: made}
	reader.Inputs = []datainput.Input{byID}
	execution, _, err := store.SubmitExecution(ctx, reader)
	if err != nil {
		t.Fatal(err)
	}
	if node := selectors.Node(string(execution.ExecutorSelector)); node != "node" {
		t.Fatalf("reader planned onto %q", node)
	}
	wait := func() string {
		t.Helper()
		body, _ := json.Marshal([]datainput.Input{byID})
		why, err := data.InputsWaitTx(ctx, store.db, declared, execution.ProjectScopeID, string(execution.ExecutorSelector), string(body))
		if err != nil {
			t.Fatal(err)
		}
		return why
	}
	if why := wait(); strings.Contains(why, "made again") {
		t.Fatalf("before the store is forgotten, the reader already waits for it to be made again: %q", why)
	}

	forget := func(storeID string, confirm bool) (data.ForgetResult, error) {
		return store.ForgetStore(ctx, data.ForgetRequest{Store: storeID, Confirm: confirm}, "operator-test")
	}
	for _, c := range []struct{ store, want string }{
		{"", "name the store"},
		{"w-scratch", "is declared"},
		{"nowhere", "no record names store nowhere"},
	} {
		if _, err := forget(c.store, true); !errors.Is(err, data.ErrForgetRefused) || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("forget %q: %v", c.store, err)
		}
	}
	pveExecutor(true)
	if _, err := forget("pve-store", true); !errors.Is(err, data.ErrForgetRefused) || !strings.Contains(err.Error(), "pve-exec on pve") {
		t.Fatalf("forget with pve-exec enabled: %v", err)
	}
	pveExecutor(false)

	type state struct {
		state, source, lifecycle string
		dropped                  bool
		transfer, packPath       string
	}
	stateOf := func(id string) state {
		t.Helper()
		var s state
		if err := store.db.QueryRowContext(ctx, `SELECT state,source_state,lifecycle,dropped_at IS NOT NULL,COALESCE(transfer_state,''),COALESCE(pack_path,'') FROM data_objects WHERE id=$1`, id).
			Scan(&s.state, &s.source, &s.lifecycle, &s.dropped, &s.transfer, &s.packPath); err != nil {
			t.Fatal(err)
		}
		return s
	}
	countOf := func(query string, args ...any) int {
		t.Helper()
		var n int
		if err := store.db.QueryRowContext(ctx, query, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := stateOf("obj_kept_lost")
	dry, err := forget("pve-store", false)
	if err != nil {
		t.Fatal(err)
	}
	if dry.Forgotten || stateOf("obj_kept_lost") != before || countOf(`SELECT COUNT(*) FROM object_copies WHERE store_id='pve-store'`) != 2 ||
		countOf(`SELECT COUNT(*) FROM coordination_events WHERE event_type IN('data_forgotten','store_forgotten')`) != 0 {
		t.Fatalf("a dry run changed something: %+v", dry)
	}
	got, err := forget("pve-store", true)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Forgotten || len(got.Nodes) != 1 || got.Nodes[0] != "pve" || len(got.Objects) != len(dry.Objects) || len(got.Records) != len(dry.Records) {
		t.Fatalf("forgotten %+v, the dry run said %+v", got, dry)
	}
	by := map[string]data.ForgottenObject{}
	for _, o := range got.Objects {
		by[o.ObjectID] = o
	}
	if _, ok := by["obj_source_here"]; ok || len(by) != 8 {
		t.Fatalf("objects settled: %+v", got.Objects)
	}
	for id, want := range map[string]state{
		made:              {state: "packed", source: data.SourceEvicted, lifecycle: data.LifecycleTemporal},
		"obj_packing":     {state: "abandoned", source: data.SourceDeleted, lifecycle: data.LifecycleDurable, packPath: "/srv/kairo"},
		"obj_kept_copy":   {state: "packed", source: data.SourceDeleted, lifecycle: data.LifecycleDurable, packPath: "/srv/kairo"},
		"obj_kept_lost":   {state: "packed", source: data.SourceDeleted, lifecycle: data.LifecycleTemporal, dropped: true, packPath: "/srv/kairo"},
		"obj_snap":        {state: "packed", source: data.SourceDeleted, lifecycle: data.LifecycleTemporal, dropped: true, packPath: "/srv/kairo"},
		"obj_owner":       {state: "packed", source: data.SourceKept, lifecycle: data.LifecycleDurable, packPath: "/srv/kairo"},
		"obj_transfer":    {state: "packed", source: data.SourceEvicted, lifecycle: data.LifecycleTemporal},
		"obj_gone_copy":   {state: "packed", source: data.SourceDeleted, lifecycle: data.LifecycleTemporal, dropped: true, packPath: "/var/kairo"},
		"obj_source_here": {state: "packed", source: data.SourceKept, lifecycle: data.LifecycleDurable, packPath: "/var/kairo"},
	} {
		if s := stateOf(id); s != want {
			t.Errorf("%s: %+v, want %+v", id, s, want)
		}
	}
	if !by["obj_kept_lost"].Lost || !by["obj_gone_copy"].Lost || by["obj_kept_copy"].Lost || by["obj_owner"].Lost || by["obj_transfer"].Transfer != "packed" ||
		!strings.Contains(by["obj_owner"].Note, "owner") {
		t.Errorf("reported %+v", got.Objects)
	}
	if n := countOf(`SELECT COUNT(*) FROM object_copies WHERE store_id='e-durable' AND state='verified'`); n != 2 {
		t.Errorf("%d verified copies left on e-durable, want obj_kept_copy's and obj_owner's", n)
	}
	if n := countOf(`SELECT COUNT(*) FROM object_copies WHERE store_id='pve-store'`); n != 0 {
		t.Errorf("%d copies left on the forgotten store", n)
	}
	if n := countOf(`SELECT COUNT(*) FROM object_placements WHERE store_id='pve-store' OR source_store_id='pve-store'`); n != 0 {
		t.Errorf("%d placements on or fetched from the forgotten store", n)
	}
	if n := countOf(`SELECT COUNT(*) FROM object_placements WHERE object_id='obj_owner' AND store_id='w-scratch' AND state='ready'`); n != 1 {
		t.Errorf("a placement elsewhere went")
	}
	if n := countOf(`SELECT COUNT(*) FROM raw_placements WHERE store_id='pve-store'`); n != 0 {
		t.Errorf("%d raw files left on the forgotten store", n)
	}
	if n := countOf(`SELECT COUNT(*) FROM run_outputs WHERE run_id=$1 AND state='deleted'`, build.RunID); n != 1 {
		t.Errorf("the run output on the forgotten store is not deleted")
	}
	records := map[string]int64{}
	for _, r := range got.Records {
		records[r.Record] = r.Count
	}
	if records["copy"] != 2 || records["placement"] != 1 || records["fetch from it"] != 1 || records["raw file"] != 1 || records["run output"] != 1 {
		t.Errorf("records %+v", got.Records)
	}
	if n := countOf(`SELECT COUNT(*) FROM coordination_events WHERE event_type='data_forgotten' AND payload_json::jsonb->>'actor'='operator-test'`); n != 8 {
		t.Errorf("%d data_forgotten events, want 8", n)
	}
	if n := countOf(`SELECT COUNT(*) FROM coordination_events WHERE event_type='store_forgotten' AND aggregate_id='pve-store'`); n != 1 {
		t.Errorf("%d store_forgotten events", n)
	}
	var reason string
	if err := store.db.QueryRowContext(ctx, `SELECT source_reason FROM data_objects WHERE id='obj_kept_lost'`).Scan(&reason); err != nil || !strings.Contains(reason, "forgotten by operator-test") || !strings.Contains(reason, "pve") {
		t.Errorf("source reason %q %v", reason, err)
	}

	if why := wait(); !strings.Contains(why, "to be made again on node by task build") {
		t.Fatalf("once forgotten, the reader waits: %q", why)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countOf(`SELECT COUNT(*) FROM data_objects WHERE id=$1 AND regeneration_ordinal=1`, made); n != 1 {
		t.Fatalf("the forgotten output is not made again")
	}

	again, err := forget("pve-store", true)
	if err != nil || len(again.Objects) != 0 || len(again.Records) != 0 {
		t.Fatalf("forgotten again: %+v %v", again, err)
	}
}

func TestStoresForgottenOneAfterAnotherLoseWhatNeitherHoldsInEitherOrder(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "/")
	ctx := context.Background()
	if err := store.UpsertNode(ctx, Node{ID: "pve", Name: "pve", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "pve-exec", NodeID: "pve", Kind: "linux", Attributes: json.RawMessage(`{}`), Enabled: false}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "w-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "/var/kairo", Filesystem: "/"},
	)
	where := func(storeID string) (string, string) {
		if storeID == "w-scratch" {
			return "executor", "/var/kairo"
		}
		return "pve-exec", "/srv/" + storeID
	}
	object := func(id, storeID, set string) {
		t.Helper()
		executor, root := where(storeID)
		insertPacked(t, store, id, executor, storeID, root, strings.Repeat("cd", 32))
		if _, err := store.testExec(`UPDATE data_objects SET `+set+` WHERE id=$1`, id); err != nil {
			t.Fatal(err)
		}
	}
	copied := func(id, storeID string) {
		t.Helper()
		executor, root := where(storeID)
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
			VALUES($1,$2,$3,$4,'202612','verified',$5,$5,$5)`, id, storeID, executor, root, now()); err != nil {
			t.Fatal(err)
		}
	}
	placed := func(id, storeID, state string) {
		t.Helper()
		executor, root := where(storeID)
		if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at) VALUES($1,$2,$3,$4,$4||'/inputs/'||$1,$5,4,$6,$6)`,
			id, storeID, executor, root, state, now()); err != nil {
			t.Fatal(err)
		}
	}
	object("obj_placed", "a-store", `source_state='present'`)
	placed("obj_placed", "b-store", "ready")
	object("obj_import_ab", "a-store", `kind='import',source_path='/data/ab',source_state='present'`)
	copied("obj_import_ab", "b-store")
	object("obj_import_ba", "b-store", `kind='import',source_path='/data/ba',source_state='present'`)
	copied("obj_import_ba", "a-store")
	object("obj_evicting", "a-store", `source_state='present'`)
	placed("obj_evicting", "w-scratch", "evicting")
	object("obj_deleting", "w-scratch", `source_state='deleting'`)
	copied("obj_deleting", "a-store")

	forget := func(storeID string, confirm bool) (map[string]data.ForgottenObject, error) {
		t.Helper()
		got, err := store.ForgetStore(ctx, data.ForgetRequest{Store: storeID, Confirm: confirm}, "operator-test")
		by := map[string]data.ForgottenObject{}
		for _, o := range got.Objects {
			by[o.ObjectID] = o
		}
		return by, err
	}
	type state struct {
		source, lifecycle string
		dropped           bool
	}
	stateOf := func(id string) state {
		t.Helper()
		var s state
		if err := store.db.QueryRowContext(ctx, `SELECT source_state,lifecycle,dropped_at IS NOT NULL FROM data_objects WHERE id=$1`, id).Scan(&s.source, &s.lifecycle, &s.dropped); err != nil {
			t.Fatal(err)
		}
		return s
	}
	kept := state{source: data.SourcePresent, lifecycle: data.LifecycleDurable}
	lost := func(source string) state {
		return state{source: source, lifecycle: data.LifecycleTemporal, dropped: true}
	}

	_, err := forget("a-store", false)
	if !errors.Is(err, data.ErrForgetRefused) || !strings.Contains(err.Error(), "2 object(s)") || !strings.Contains(err.Error(), "obj_evicting") || !strings.Contains(err.Error(), "obj_deleting") {
		t.Fatalf("forget while the last copy elsewhere is being deleted: %v", err)
	}
	if _, err := store.testExec(`UPDATE object_placements SET state='ready' WHERE object_id='obj_evicting'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='deleted' WHERE id='obj_deleting'`); err != nil {
		t.Fatal(err)
	}

	got, err := forget("a-store", true)
	if err != nil {
		t.Fatal(err)
	}
	if !got["obj_deleting"].Lost || got["obj_evicting"].Lost || got["obj_placed"].Lost || got["obj_import_ab"].Lost || got["obj_import_ab"].NewSource != data.SourceKept {
		t.Fatalf("forgetting a-store: %+v", got)
	}
	if _, ok := got["obj_import_ba"]; ok {
		t.Fatalf("an import whose source is on b-store, not yet forgotten, settled: %+v", got["obj_import_ba"])
	}
	for id, want := range map[string]state{
		"obj_placed":    {source: data.SourceDeleted, lifecycle: data.LifecycleDurable},
		"obj_import_ab": {source: data.SourceKept, lifecycle: data.LifecycleDurable},
		"obj_import_ba": kept,
		"obj_evicting":  {source: data.SourceDeleted, lifecycle: data.LifecycleDurable},
		"obj_deleting":  lost(data.SourceDeleted),
	} {
		if s := stateOf(id); s != want {
			t.Errorf("after a-store, %s: %+v, want %+v", id, s, want)
		}
	}

	got, err = forget("b-store", true)
	if err != nil {
		t.Fatal(err)
	}
	if !got["obj_placed"].Lost || !got["obj_import_ab"].Lost || !got["obj_import_ba"].Lost || got["obj_import_ba"].NewSource != data.SourceKept {
		t.Fatalf("forgetting b-store: %+v", got)
	}
	for id, want := range map[string]state{
		"obj_placed":    lost(data.SourceDeleted),
		"obj_import_ab": lost(data.SourceKept),
		"obj_import_ba": lost(data.SourceKept),
		"obj_evicting":  {source: data.SourceDeleted, lifecycle: data.LifecycleDurable},
	} {
		if s := stateOf(id); s != want {
			t.Errorf("after b-store, %s: %+v, want %+v", id, s, want)
		}
	}
	for _, s := range []string{"a-store", "b-store"} {
		if again, err := forget(s, true); err != nil || len(again) != 0 {
			t.Errorf("%s forgotten again: %+v %v", s, again, err)
		}
	}
}
