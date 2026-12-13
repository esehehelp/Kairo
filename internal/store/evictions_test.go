package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/datainput"
	"kairo/internal/store/data"
)

func evictionFixture(t *testing.T, readerNode string) (*Store, context.Context, map[string]string, func() []string, func(int64)) {
	t.Helper()
	store := importFixture(t)
	ctx := context.Background()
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
`)); err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{}
	for _, name := range []string{"t1", "t2", "t3"} {
		imported, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{"D:/data/" + name}, Name: name, RegenerableBy: "build"})
		if err != nil {
			t.Fatal(err)
		}
		ids[name] = imported[0].ObjectID
	}
	imported, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{"D:/data/dur"}, Name: "dur"})
	if err != nil {
		t.Fatal(err)
	}
	ids["dur"] = imported[0].ObjectID
	orders, err := store.PacksToMake(ctx, "win-exec")
	if err != nil || len(orders) != 4 {
		t.Fatalf("packs %+v %v", orders, err)
	}
	sizes := map[string]int64{"t1": 100, "t2": 200, "t3": 300}
	for _, o := range orders {
		list := "path\tbytes\tsha256\tmtime_ns\nf\t1\t" + strings.Repeat("ab", 32) + "\t1\n"
		sum := sha256.Sum256([]byte(list))
		made := data.PackMade{ObjectID: o.ObjectID, ExecutorID: "win-exec", ManifestPath: "D:/kairo/packs/" + o.ObjectID + ".tar.zst.files.tsv", Files: 1, ManifestSHA256: hex.EncodeToString(sum[:])}
		if o.Identity {
			for name, id := range ids {
				if id == o.ObjectID {
					made.ContentBytes = sizes[name]
				}
			}
			made.Identity, made.Manifest = true, list
		} else {
			made.PackPath, made.PackBytes, made.ContentBytes, made.PackSHA256 = "D:/kairo/packs/"+o.ObjectID+".tar.zst", 40, 50, strings.Repeat("cd", 32)
		}
		if err := store.RecordPack(ctx, made); err != nil {
			t.Fatal(err)
		}
	}
	stamp := now()
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at,ready_at) VALUES($1,'d-scratch','win-exec','D:/kairo',$2,'ready',50,$3,$3,$3)`,
		ids["dur"], "D:/kairo/inputs/"+ids["dur"], stamp); err != nil {
		t.Fatal(err)
	}
	before := time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339Nano)
	if _, err := store.testExec(`UPDATE data_objects SET packed_at=$1 WHERE packed_at IS NOT NULL`, before); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE object_placements SET ready_at=$1`, before); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET last_used_at=$1 WHERE id=$2`, stamp, ids["t1"]); err != nil {
		t.Fatal(err)
	}
	reader := schedulerExecutionSpec("reader")
	reader.Scope.Project = "imp"
	reader.Exclusive, reader.Checkpointable, reader.Preemptible = []ExclusiveRequest{}, false, false
	reader.Inputs = []datainput.Input{{Name: "data", Data: "t2"}}
	if readerNode != "" {
		reader.ExecutorSelector = json.RawMessage(`{"labels":{"environment":"wsl2"},"node":"` + readerNode + `"}`)
	}
	if _, _, err := store.SubmitExecution(ctx, reader); err != nil {
		t.Fatal(err)
	}
	evictions := func() []string {
		t.Helper()
		orders, err := store.EvictionsToMake(ctx, "win-exec", nil)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, o := range orders {
			name := ""
			for n, id := range ids {
				if id == o.ObjectID {
					name = n
				}
			}
			if o.StoreID != "d-scratch" || o.Root != "D:/kairo" {
				t.Fatalf("order %+v", o)
			}
			got = append(got, o.Kind+":"+name)
		}
		return got
	}
	observe := func(free int64) {
		t.Helper()
		total := int64(10000)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-scratch", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
			t.Fatal(err)
		}
	}
	return store, ctx, ids, evictions, observe
}

func TestAStoreShortOfRoomEvictsWhatCanBeHadAgain(t *testing.T) {
	store, ctx, ids, evictions, observe := evictionFixture(t, "")
	if got := evictions(); len(got) != 0 {
		t.Fatalf("evicted with no report of the store: %v", got)
	}
	observe(1500)
	if got := evictions(); len(got) != 0 {
		t.Fatalf("evicted above the floor: %v", got)
	}
	history(t, store, "node-disk-D:", 30*time.Minute, 1950)
	history(t, store, "node-disk-D:", 10*time.Minute, 1500)
	if got := evictions(); len(got) != 0 {
		t.Fatalf("evicted with room for the growth: %v", got)
	}
	big, roomy := int64(10*data.MinFetchHeadroom), int64(data.MinFetchHeadroom+520)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-scratch", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &big, FreeBytes: &roomy}); err != nil {
		t.Fatal(err)
	}
	if got := evictions(); len(got) != 0 {
		t.Fatalf("evicted with room for the floor and the growth: %v", got)
	}
	if _, err := store.testExec(`INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,created_at,updated_at) VALUES($1,'d-scratch','win-exec','D:/kairo',$2,'fetching',$3,$3)`,
		ids["t1"], "D:/kairo/inputs/"+ids["t1"], now()); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(evictions(), ","); got != "placement:dur" {
		t.Fatalf("evictions for a fetch on top of the growth: %s", got)
	}
	if _, err := store.testExec(`DELETE FROM object_placements WHERE state='fetching'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE object_placements SET state='ready' WHERE object_id=$1`, ids["dur"]); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`DELETE FROM resource_history`); err != nil {
		t.Fatal(err)
	}
	observe(660)
	if _, err := store.testExec(`UPDATE store_observations SET observed_at='2000-01-01T00:00:00Z' WHERE store_id='d-scratch'`); err != nil {
		t.Fatal(err)
	}
	want := "placement:dur,temporal:t3"
	if got := strings.Join(evictions(), ","); got != want {
		t.Fatalf("evictions %s, want %s", got, want)
	}
	if got := strings.Join(evictions(), ","); got != want {
		t.Fatalf("asked again: %s, want %s (nothing more while they are claimed)", got, want)
	}
	declared, err := data.DeclaredStores(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	var projectID string
	if err := store.db.QueryRowContext(ctx, `SELECT project_scope_id FROM data_objects WHERE id=$1`, ids["t3"]).Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"t3", "dur"} {
		src, err := data.InputSourceTx(ctx, store.db, declared, projectID, datainput.Input{Name: "x", Data: name})
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range src.Places {
			if p.StoreID == "d-scratch" || name == "t3" {
				t.Fatalf("%s read where it is being evicted: %+v", name, src.Places)
			}
		}
	}
	if err := store.SettleEviction(ctx, data.EvictionSettled{ObjectID: ids["t3"], Kind: data.EvictTemporal, StoreID: "d-scratch", ExecutorID: "executor", Evicted: true}); err == nil {
		t.Fatal("settled by an executor not its own")
	}
	settle := func(name, kind string) {
		t.Helper()
		if err := store.SettleEviction(ctx, data.EvictionSettled{ObjectID: ids[name], Kind: kind, StoreID: "d-scratch", ExecutorID: "win-exec", Evicted: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`UPDATE coordination_events SET created_at='2000-01-01T00:00:00.1Z' WHERE event_type='evicted' AND aggregate_id=$1`, ids[name]); err != nil {
			t.Fatal(err)
		}
	}
	settle("t3", data.EvictTemporal)
	if got := strings.Join(evictions(), ","); got != "placement:dur" {
		t.Fatalf("after the temporal eviction settled: %s", got)
	}
	settle("dur", data.EvictPlacement)
	settle("t3", data.EvictTemporal)
	if got := evictions(); len(got) != 0 {
		t.Fatalf("evicted again on the same report: %v", got)
	}
	var placements int
	var sourceState string
	var trim int64
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM object_placements`).Scan(&placements); err != nil || placements != 0 {
		t.Fatalf("placements %d %v", placements, err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT source_state FROM data_objects WHERE id=$1`, ids["t3"]).Scan(&sourceState); err != nil || sourceState != "evicted" {
		t.Fatalf("t3 %s %v", sourceState, err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT requested_bytes FROM node_trims WHERE node_id='node'`).Scan(&trim); err != nil || trim != 350 {
		t.Fatalf("trim %d %v", trim, err)
	}
	observe(660)
	if got := strings.Join(evictions(), ","); got != "temporal:t1" {
		t.Fatalf("evictions %s", got)
	}
	if err := store.SettleEviction(ctx, data.EvictionSettled{ObjectID: ids["t1"], Kind: data.EvictTemporal, StoreID: "d-scratch", ExecutorID: "win-exec", Reason: "not evicted: changed"}); err != nil {
		t.Fatal(err)
	}
	var reason string
	if err := store.db.QueryRowContext(ctx, `SELECT source_state,COALESCE(source_reason,'') FROM data_objects WHERE id=$1`, ids["t1"]).Scan(&sourceState, &reason); err != nil || sourceState != "present" || reason != "not evicted: changed" {
		t.Fatalf("t1 %s %q %v", sourceState, reason, err)
	}
	if got := evictions(); len(got) != 0 {
		t.Fatalf("kept, ordered again at once: %v", got)
	}
	if _, err := store.testExec(`UPDATE data_objects SET updated_at='2026-01-01T00:00:00Z' WHERE id=$1`, ids["t1"]); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(evictions(), ","); got != "temporal:t1" {
		t.Fatalf("an hour on: %s", got)
	}
	if err := store.SettleEviction(ctx, data.EvictionSettled{ObjectID: "obj_x", Kind: "other", StoreID: "d-scratch", ExecutorID: "win-exec"}); err == nil {
		t.Fatal("an eviction of no kind settled")
	}
}

func TestEvictionReadsTheLiveFreeSpaceAndCountsWhatIsBeingPacked(t *testing.T) {
	store, ctx, _, evictions, observe := evictionFixture(t, "")
	observe(9000)
	if got := evictions(); len(got) != 0 {
		t.Fatalf("evicted with room: %v", got)
	}
	at := time.Now().UTC()
	total, free := int64(10000), int64(10)
	if err := store.ApplyObservationBatch(ctx, "node-fs", nil, []Observation{{ResourceID: "node-disk-D:", ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}}, nil); err != nil {
		t.Fatal(err)
	}
	got := evictions()
	if len(got) == 0 {
		t.Fatal("not evicted though the filesystem's live free space is short")
	}
	for _, o := range got {
		if o == "temporal:t2" {
			t.Fatalf("evicted what a waiting execution reads: %v", got)
		}
	}
	if _, err := store.testExec(`DELETE FROM resource_observations WHERE resource_id='node-disk-D:'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE object_placements SET state='ready' WHERE state='evicting'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET source_state='present' WHERE source_state='evicting'`); err != nil {
		t.Fatal(err)
	}
	observe(9000)
	if got := evictions(); len(got) != 0 {
		t.Fatalf("evicted with room again: %v", got)
	}
	insertPacked(t, store, "obj_out", "win-exec", "d-scratch", "D:/kairo", strings.Repeat("ef", 32))
	if _, err := store.testExec(`UPDATE data_objects SET state='packing',kind='output',source_id='exe_big',lifecycle='durable' WHERE id='obj_out'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO run_outputs(run_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at) VALUES('exe_big','d-scratch','win-exec','D:/kairo','D:/kairo/outputs/exe_big','active',9000,$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if got := evictions(); len(got) == 0 {
		t.Fatal("not evicted for an output being packed")
	}
}

func TestAnInputPinsItsCopiesOnlyOnTheNodeItsReaderRunsOn(t *testing.T) {
	for node, pinned := range map[string]bool{"": true, "node": true, "other": false} {
		t.Run("reader on "+node, func(t *testing.T) {
			store, ctx, _, evictions, observe := evictionFixture(t, node)
			if _, err := store.testExec(`UPDATE execution_requests SET inputs_json='[{"name":"data","data":"t2"},{"name":"d","data":"dur"}]' WHERE inputs_json IS NOT NULL`); err != nil {
				t.Fatal(err)
			}
			observe(1)
			temporal, placement := false, false
			for _, o := range evictions() {
				temporal = temporal || o == "temporal:t2"
				placement = placement || o == "placement:dur"
			}
			if temporal {
				t.Fatalf("the only content of t2, which a reader on %q waits for, evicted", node)
			}
			if placement == pinned {
				t.Fatalf("dur's copy here evicted %v with its reader on %q", placement, node)
			}
			sha := strings.Repeat("9a", 32)
			if _, err := store.testExec(`UPDATE execution_requests SET streams_json=$1 WHERE inputs_json IS NOT NULL`, `[{"files":{"r":[{"url":"https://x/r","sha256":"`+sha+`"}]}}]`); err != nil {
				t.Fatal(err)
			}
			why, err := data.RawPinnedOnNodeTx(ctx, store.db, sha, "node")
			if err != nil || (why != "") != pinned {
				t.Fatalf("raw pinned %q %v", why, err)
			}
			if why, err := data.RawPinnedOnNodeTx(ctx, store.db, strings.Repeat("00", 32), "node"); err != nil || why != "" {
				t.Fatalf("another raw pinned %q %v", why, err)
			}
		})
	}
}

func TestRawFilesWaitingForRoomAreRoomToMake(t *testing.T) {
	store, ctx, ids, evictions, observe := evictionFixture(t, "")
	observe(1000)
	if got := evictions(); len(got) != 0 {
		t.Fatalf("evicted at the floor: %v", got)
	}
	orders, err := store.EvictionsToMake(ctx, "win-exec", map[string]int64{"d-scratch": 30, "elsewhere": 1 << 40})
	if err != nil || len(orders) != 1 || orders[0].Kind != "placement" || orders[0].ObjectID != ids["dur"] {
		t.Fatalf("evictions for raw files waiting at the floor: %+v: %v", orders, err)
	}
}

func TestADroppedImportMadeWithoutDeleteSourceKeepsItsDirectoryWhenRoomIsNeeded(t *testing.T) {
	store, _, ids, evictions, observe := evictionFixture(t, "")
	if _, err := store.testExec(`DELETE FROM object_placements WHERE object_id=$1`, ids["dur"]); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET lifecycle='temporal',dropped_at=$1,last_used_at=NULL WHERE id=$2`, now(), ids["dur"]); err != nil {
		t.Fatal(err)
	}
	observe(10)
	got := strings.Join(evictions(), ",")
	if strings.Contains(got, "temporal:dur") {
		t.Fatalf("the directory of an import made without --delete-source, dropped, evicted for room: %s", got)
	}
	if !strings.Contains(got, "temporal:t3") {
		t.Fatalf("a regenerable import not evicted for room: %s", got)
	}
}
