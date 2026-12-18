package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

func TestValueEvictionProtectsSharedIntermediateAndEvictsCheapChild(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "win-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"wsl2"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store, machine.Store{ID: "d-vol", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"})

	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "ml"
[[tasks]]
name = "embed"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["embed"]
cwd = "/work"
regenerable = true
[[tasks]]
name = "view"
queue = "q"
depends_on = ["embed"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["view"]
cwd = "/work"
regenerable = true
[[tasks.execution.inputs]]
name = "emb"
task = "embed"
[[tasks]]
name = "eval1"
queue = "q"
depends_on = ["embed", "view"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["eval1"]
cwd = "/work"
[[tasks.execution.inputs]]
name = "emb"
task = "embed"
[[tasks]]
name = "eval2"
queue = "q"
depends_on = ["embed", "view"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["eval2"]
cwd = "/work"
[[tasks.execution.inputs]]
name = "emb"
task = "embed"
`)); err != nil {
		t.Fatal(err)
	}

	var projectID, embedTaskID, viewTaskID string
	if err := store.db.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key='ml'`).Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name='embed'`, projectID).Scan(&embedTaskID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name='view'`, projectID).Scan(&viewTaskID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET state='succeeded' WHERE task_scope_id IN($1,$2)`, embedTaskID, viewTaskID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET state='cancelled' WHERE project_scope_id=$1 AND name IN('eval1','eval2')`, projectID); err != nil {
		t.Fatal(err)
	}

	stamp := time.Now().UTC().Add(-2 * time.Hour)
	embedStart := stamp.Add(-2 * time.Hour).Format(time.RFC3339Nano)
	embedEnd := stamp.Format(time.RFC3339Nano)
	viewStart := stamp.Add(time.Minute).Format(time.RFC3339Nano)
	viewEnd := stamp.Add(2 * time.Minute).Format(time.RFC3339Nano)

	if _, err := store.testExec(`INSERT INTO execution_requests(id,project_scope_id,task_scope_id,client_request_id,spec_digest,state,argv_json,cwd,executor_selector_json,submitted_at,started_at,terminal_at,terminal_cause,regenerable)
		VALUES('exe_embed',$1,$2,'c1','d1','terminal','["embed"]','/work','{}',$3,$3,$4,'process_exit',true),
		('exe_view',$1,$5,'c2','d2','terminal','["view"]','/work','{}',$6,$6,$7,'process_exit',true)`,
		projectID, embedTaskID, embedStart, embedEnd, viewTaskID, viewStart, viewEnd); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO attempts(id,execution_id,state,executor_id,coordination_epoch,started_at,exited_at,exit_code,inputs_json)
		VALUES('att_embed','exe_embed','quiesced','win-exec',1,$1,$2,0,NULL),
		('att_view','exe_view','quiesced','win-exec',1,$3,$4,0,$5)`,
		embedStart, embedEnd, viewStart, viewEnd, `[{"name":"emb","object":"obj_embed"}]`); err != nil {
		t.Fatal(err)
	}

	list := "path\tbytes\tsha256\tmtime_ns\nf\t1\t" + strings.Repeat("ab", 32) + "\t1\n"
	sum := sha256.Sum256([]byte(list))
	listSHA := hex.EncodeToString(sum[:])
	size := int64(10 << 30)
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,source_state,producer_task_scope_id,content_bytes,pack_bytes,manifest_sha256,manifest,last_used_at,created_at,updated_at,packed_at)
		VALUES('obj_embed','output','exe_embed','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_embed',$1,'packed','temporal','present',$2,$3,0,$4,$5,$6,$6,$6,$6),
		('obj_view','output','exe_view','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_view',$1,'packed','temporal','present',$7,$3,0,$4,$5,$8,$8,$8,$8)`,
		projectID, embedTaskID, size, listSHA, list, embedEnd, viewTaskID, viewEnd); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO run_outputs(run_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at)
		VALUES('exe_embed','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_embed','active',$1,$2,$2),
		('exe_view','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_view','active',$1,$3,$3)`,
		size, embedEnd, viewEnd); err != nil {
		t.Fatal(err)
	}

	res, err := store.DataValues(ctx, data.DataValuesFilter{Store: "d-vol", SimulateFree: size})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Objects) != 2 || res.Objects[0].ObjectID != "obj_view" || res.Objects[1].ObjectID != "obj_embed" {
		t.Fatalf("ranked values: %+v, want [obj_view, obj_embed]", res.Objects)
	}
	if res.Objects[0].RegenSeconds > 120 || res.Objects[1].RegenSeconds < 7000 {
		t.Fatalf("unexpected regen seconds: view=%v embed=%v", res.Objects[0].RegenSeconds, res.Objects[1].RegenSeconds)
	}
	if len(res.Simulated) != 1 || res.Simulated[0].ObjectID != "obj_view" {
		t.Fatalf("simulated free: %+v, want [obj_view]", res.Simulated)
	}

	total, free := int64(100<<30), int64(5<<30)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-vol", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	orders, err := store.EvictionsToMake(ctx, "win-exec", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(orders) != 1 || orders[0].ObjectID != "obj_view" {
		t.Fatalf("value eviction chose %+v, want [obj_view] (LRU would have evicted older obj_embed)", orders)
	}

	var payload string
	if err := store.db.QueryRowContext(ctx, `SELECT payload_json FROM coordination_events WHERE event_type='eviction_ordered' AND aggregate_id='obj_view' ORDER BY sequence DESC LIMIT 1`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(payload, `"policy":"value"`) || !strings.Contains(payload, `"delta_seconds"`) {
		t.Fatalf("eviction_ordered payload lacks valuation metadata: %s", payload)
	}
}

func TestValueEvictionPrefersFastLocalTemporalOverSlowWANPlacementAndRespectsLRUFallback(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertNode(ctx, Node{ID: "org", Name: "org", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "org", "/")
	if err := store.UpsertExecutor(ctx, Executor{ID: "win-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"wsl2"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "org-exec", NodeID: "org", Kind: "linux", Attributes: json.RawMessage(`{"pack_addr":"192.0.2.20:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	spec := storesSpec(
		machine.Store{ID: "d-vol", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "org-dur", Class: machine.StoreDurable, Node: "org", Executor: "org-exec", Root: "/srv/durable", Filesystem: "/"},
	)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "org"})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}

	if _, err := store.testExec(`INSERT INTO fabric_nodes(node_id,public_key,address,listen_port,endpoints_json,routing,created_at,updated_at)
		VALUES('node','key-node','10.66.0.1',51820,'[]',true,$1,$1),('org','key-org','10.66.0.2',51820,'[]',true,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	reportLink(t, store, "node", "org", 50, 5000000)

	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "wan"
[[tasks]]
name = "prep"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["prep"]
cwd = "/work"
regenerable = true
`)); err != nil {
		t.Fatal(err)
	}
	var projectID, prepTaskID string
	if err := store.db.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key='wan'`).Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name='prep'`, projectID).Scan(&prepTaskID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET state='succeeded' WHERE task_scope_id=$1`, prepTaskID); err != nil {
		t.Fatal(err)
	}

	t0 := time.Now().UTC().Add(-time.Hour)
	tStart := t0.Format(time.RFC3339Nano)
	tEnd := t0.Add(15 * time.Second).Format(time.RFC3339Nano)
	if _, err := store.testExec(`INSERT INTO execution_requests(id,project_scope_id,task_scope_id,client_request_id,spec_digest,state,argv_json,cwd,executor_selector_json,submitted_at,started_at,terminal_at,terminal_cause,regenerable)
		VALUES('exe_prep',$1,$2,'c1','d1','terminal','["prep"]','/work','{}',$3,$3,$4,'process_exit',true)`, projectID, prepTaskID, tStart, tEnd); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO attempts(id,execution_id,state,executor_id,coordination_epoch,started_at,exited_at,exit_code)
		VALUES('att_prep','exe_prep','quiesced','win-exec',1,$1,$2,0)`, tStart, tEnd); err != nil {
		t.Fatal(err)
	}

	sha := strings.Repeat("aa", 32)
	size := int64(10 << 30)
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,source_state,content_bytes,pack_bytes,pack_sha256,manifest_sha256,last_used_at,created_at,updated_at,packed_at)
		VALUES('obj_wan','import','obj_wan','org-dur','org-exec','/srv/durable','/src/model',$1,'packed','durable','deleted',$2,$2,$3,$3,$4,$4,$4,$4)`,
		projectID, size, sha, tStart); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,path,manifest_path,created_at,updated_at,verified_at)
		VALUES('obj_wan','org-dur','org-exec','/srv/durable','202612','verified','/srv/durable/objects/202612/obj_wan.tar.zst','/srv/durable/objects/202612/obj_wan.tar.zst.files.tsv',$1,$1,$1)`, tStart); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at,ready_at)
		VALUES('obj_wan','d-vol','win-exec','D:/kairo','D:/kairo/inputs/obj_wan','ready',$1,$2,$2,$2)`, size, tStart); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,source_state,producer_task_scope_id,content_bytes,pack_bytes,manifest_sha256,manifest,last_used_at,created_at,updated_at,packed_at)
		VALUES('obj_prep','output','exe_prep','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_prep',$1,'packed','temporal','present',$2,$3,0,$4,'',$5,$5,$5,$5)`,
		projectID, prepTaskID, size, sha, tEnd); err != nil {
		t.Fatal(err)
	}

	total, free := int64(100<<30), int64(5<<30)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-vol", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	orders, err := store.EvictionsToMake(ctx, "win-exec", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(orders) != 1 || orders[0].ObjectID != "obj_prep" {
		t.Fatalf("value policy evicted %+v, want [obj_prep] (15s local rebuild vs ~2684s WAN fetch)", orders)
	}

	if _, err := store.testExec(`UPDATE data_objects SET source_state='present' WHERE id='obj_prep'`); err != nil {
		t.Fatal(err)
	}
	store.SetDataPolicy(data.DataPolicy{EvictionPolicy: data.EvictionPolicyLRU})
	orders, err = store.EvictionsToMake(ctx, "win-exec", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(orders) != 1 || orders[0].ObjectID != "obj_wan" {
		t.Fatalf("lru fallback evicted %+v, want [obj_wan]", orders)
	}
}

func TestValueEvictionProtectsNonReproducibleAndBrokenAncestorTemporal(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "win-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"wsl2"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store, machine.Store{ID: "d-vol", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"})

	if _, err := store.ApplyProject(ctx, projectSpec(t, `schema_version = 1
[project]
name = "prot"
[[tasks]]
name = "flaky"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["flaky"]
cwd = "/work"
regenerable = true
[[tasks]]
name = "derived"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["derived"]
cwd = "/work"
regenerable = true
`)); err != nil {
		t.Fatal(err)
	}
	var projectID, flakyTaskID, derivedTaskID string
	if err := store.db.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key='prot'`).Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name='flaky'`, projectID).Scan(&flakyTaskID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name='derived'`, projectID).Scan(&derivedTaskID); err != nil {
		t.Fatal(err)
	}

	stamp := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)
	sha := strings.Repeat("bb", 32)
	size := int64(5 << 30)
	if _, err := store.testExec(`INSERT INTO execution_requests(id,project_scope_id,task_scope_id,client_request_id,spec_digest,state,argv_json,cwd,executor_selector_json,submitted_at,started_at,terminal_at,terminal_cause,regenerable)
		VALUES('exe_flaky',$1,$2,'c1','d1','terminal','["flaky"]','/work','{}',$3,$3,$3,'process_exit',true),
		('exe_derived',$1,$4,'c2','d2','terminal','["derived"]','/work','{}',$3,$3,$3,'process_exit',true)`,
		projectID, flakyTaskID, stamp, derivedTaskID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO attempts(id,execution_id,state,executor_id,coordination_epoch,started_at,exited_at,exit_code,inputs_json)
		VALUES('att_derived','exe_derived','quiesced','win-exec',1,$1,$1,0,$2)`, stamp, `[{"name":"raw","object":"obj_dropped"}]`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,source_state,producer_task_scope_id,content_bytes,pack_bytes,manifest_sha256,manifest,regeneration_problem,dropped_at,created_at,updated_at,packed_at)
		VALUES('obj_flaky_prev','output','exe_old','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_old',$1,'packed','temporal','evicted',$2,$3,0,$4,'','1 files changed',NULL,$5,$5,$5),
		('obj_flaky_cur','output','exe_flaky','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_flaky',$1,'packed','temporal','present',$2,$3,0,$4,'',NULL,NULL,$5,$5,$5),
		('obj_dropped','import','obj_dropped','d-vol','win-exec','D:/kairo','D:/src/raw',$1,'packed','temporal','evicted',NULL,$3,0,$4,'',NULL,$5,$5,$5,$5),
		('obj_derived','output','exe_derived','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_derived',$1,'packed','temporal','present',$6,$3,0,$4,'',NULL,NULL,$5,$5,$5)`,
		projectID, flakyTaskID, size, sha, stamp, derivedTaskID); err != nil {
		t.Fatal(err)
	}

	total, free := int64(20<<30), int64(1<<30)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-vol", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	orders, err := store.EvictionsToMake(ctx, "win-exec", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(orders) != 0 {
		t.Fatalf("protected non-reproducible / broken-ancestor objects were evicted: %+v", orders)
	}
	res, err := store.DataValues(ctx, data.DataValuesFilter{Store: "d-vol"})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Objects) != 2 {
		t.Fatalf("values count = %d, want 2: %+v", len(res.Objects), res.Objects)
	}
	for _, o := range res.Objects {
		if o.Evictable || o.ProtectedReason == "" {
			t.Fatalf("expected %s protected: %+v", o.ObjectID, o)
		}
	}
}

func TestValueEvictionCountsTransitivePendingDownstreamDemand(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "win-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"wsl2"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store, machine.Store{ID: "d-vol", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"})

	var b strings.Builder
	b.WriteString(`schema_version = 1
[project]
name = "fanout"
[[tasks]]
name = "mid"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["mid"]
cwd = "/work"
regenerable = true
[[tasks]]
name = "step2"
queue = "q"
depends_on = ["mid"]
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["step2"]
cwd = "/work"
regenerable = true
[[tasks.execution.inputs]]
name = "m"
task = "mid"
[[tasks]]
name = "heavy_leaf"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = ["leaf"]
cwd = "/work"
regenerable = true
`)
	for _, name := range []string{"d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8", "d9", "d10"} {
		b.WriteString("[[tasks]]\nname = \"" + name + "\"\nqueue = \"q\"\ndepends_on = [\"step2\"]\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"" + name + "\"]\ncwd = \"/work\"\n[[tasks.execution.inputs]]\nname = \"s\"\ntask = \"step2\"\n")
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, b.String())); err != nil {
		t.Fatal(err)
	}
	var projectID, midTaskID, step2TaskID, leafTaskID string
	if err := store.db.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key='fanout'`).Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	for dst, name := range map[*string]string{&midTaskID: "mid", &step2TaskID: "step2", &leafTaskID: "heavy_leaf"} {
		if err := store.db.QueryRowContext(ctx, `SELECT task_scope_id FROM orchestration_tasks WHERE project_scope_id=$1 AND name=$2`, projectID, name).Scan(dst); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET state='succeeded' WHERE task_scope_id IN($1,$2,$3)`, midTaskID, step2TaskID, leafTaskID); err != nil {
		t.Fatal(err)
	}

	tBase := time.Now().UTC().Add(-time.Hour)
	midS, midE := tBase.Add(-10*time.Minute).Format(time.RFC3339Nano), tBase.Format(time.RFC3339Nano)
	step2S, step2E := tBase.Format(time.RFC3339Nano), tBase.Add(time.Minute).Format(time.RFC3339Nano)
	leafS, leafE := tBase.Add(-40*time.Minute).Format(time.RFC3339Nano), tBase.Add(2*time.Minute).Format(time.RFC3339Nano)
	if _, err := store.testExec(`INSERT INTO execution_requests(id,project_scope_id,task_scope_id,client_request_id,spec_digest,state,argv_json,cwd,executor_selector_json,submitted_at,started_at,terminal_at,terminal_cause,regenerable)
		VALUES('exe_mid',$1,$2,'c1','d1','terminal','["mid"]','/work','{}',$3,$3,$4,'process_exit',true),
		('exe_step2',$1,$5,'c2','d2','terminal','["step2"]','/work','{}',$6,$6,$7,'process_exit',true),
		('exe_leaf',$1,$8,'c3','d3','terminal','["leaf"]','/work','{}',$9,$9,$10,'process_exit',true)`,
		projectID, midTaskID, midS, midE, step2TaskID, step2S, step2E, leafTaskID, leafS, leafE); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO attempts(id,execution_id,state,executor_id,coordination_epoch,started_at,exited_at,exit_code,inputs_json)
		VALUES('att_mid','exe_mid','quiesced','win-exec',1,$1,$2,0,NULL),
		('att_step2','exe_step2','quiesced','win-exec',1,$3,$4,0,$5),
		('att_leaf','exe_leaf','quiesced','win-exec',1,$6,$7,0,NULL)`,
		midS, midE, step2S, step2E, `[{"name":"m","object":"obj_mid"}]`, leafS, leafE); err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("cc", 32)
	size := int64(10 << 30)
	if _, err := store.testExec(`INSERT INTO data_objects(id,kind,source_id,store_id,executor_id,root,source_path,project_scope_id,state,lifecycle,source_state,producer_task_scope_id,content_bytes,pack_bytes,manifest_sha256,manifest,last_used_at,created_at,updated_at,packed_at)
		VALUES('obj_mid','output','exe_mid','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_mid',$1,'packed','temporal','present',$2,$3,0,$4,'',$5,$5,$5,$5),
		('obj_step2','output','exe_step2','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_step2',$1,'packed','temporal','evicted',$6,$3,0,$4,'',$7,$7,$7,$7),
		('obj_leaf','output','exe_leaf','d-vol','win-exec','D:/kairo','D:/kairo/outputs/exe_leaf',$1,'packed','temporal','present',$8,$3,0,$4,'',$9,$9,$9,$9)`,
		projectID, midTaskID, size, sha, midE, step2TaskID, step2E, leafTaskID, leafE); err != nil {
		t.Fatal(err)
	}

	total, free := int64(100<<30), int64(5<<30)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-vol", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	orders, err := store.EvictionsToMake(ctx, "win-exec", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(orders) != 1 || orders[0].ObjectID != "obj_leaf" {
		t.Fatalf("evicted %+v, want [obj_leaf] (10 pending tasks transitively depend on obj_mid through evicted obj_step2)", orders)
	}
}
