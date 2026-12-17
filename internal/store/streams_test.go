package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"kairo/internal/loader"
	"kairo/internal/machine"
	"kairo/internal/orchestration"
	"kairo/internal/store/data"
)

func TestATaskIsLaunchedWithItsStreams(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "ctr", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"environment":"wsl2","runtime":"incus"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	usableScratch(t, store, "node", "ctr")
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "ram", NodeID: "node", ProviderID: "gpu-provider", Kind: "ram", StableIdentity: "physical-memory", Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	total, free := int64(64<<30), int64(40<<30)
	observed := time.Now().UTC()
	if err := store.RecordObservation(ctx, Observation{ResourceID: "ram", ObservedAt: observed.Format(time.RFC3339Nano), ValidUntil: observed.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	const url = "https://example.org/corpus/part-0.jsonl.zst"
	body := "schema_version = 1\n[project]\nname = \"streamed\"\n[images.py]\nref = \"python:3.12\"\n" +
		"[raws.corpus]\nurls = [\"" + url + "\"]\n" +
		"[streams.mix-1]\nsources = [ { raw = \"corpus\", format = \"jsonl.zst\", field = \"text\" } ]\nshuffle = { seed = 9, block = 64 }\nmemory_bytes = 268435456\n" +
		"[[tasks]]\nname = \"train\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"python\", \"-V\"]\ncwd = \"/\"\nimage = \"py\"\nstreams = [\"mix-1\"]\nstream_records = { mix-1 = 1000 }\n" +
		"[tasks.execution.executor]\nlabels = { environment = \"wsl2\" }\n"
	v := projectSpec(t, body)
	v.Manifest.ImagePins = map[string]string{"py": testImagePin}
	v, err := orchestration.Normalize(v.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, v); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "ctr")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if len(launch.Streams) != 1 {
		t.Fatalf("streams %+v", launch.Streams)
	}
	said := loader.Status{World: 2, Ranks: []loader.RankStatus{{Rank: 0, Position: loader.Position{Record: 7}, Taker: true, Taken: 70}, {Rank: 1}}}
	for _, taken := range []int64{70, 90} {
		said.Ranks[0].Taken = taken
		if err := store.RecordAttemptStreams(ctx, launch.Attempt.ID, []data.AttemptStream{{Stream: "mix-1", Status: said}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.RecordAttemptStreams(ctx, launch.Attempt.ID, []data.AttemptStream{{Stream: "other", Status: said}}); !errors.Is(err, data.ErrStreamReportRefused) {
		t.Fatalf("a stream it does not read: %v", err)
	}
	if err := store.RecordAttemptStreams(ctx, "att_none", []data.AttemptStream{{Stream: "mix-1", Status: said}}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("no such attempt: %v", err)
	}
	detail, err := store.GetTaskDetail(ctx, "streamed", "train")
	if err != nil || len(detail.Executions) != 1 || len(detail.Executions[0].Attempts) != 1 {
		t.Fatalf("detail %+v %v", detail.Executions, err)
	}
	if got := detail.Executions[0].Attempts[0].Streams; len(got) != 1 || got[0].Stream != "mix-1" || got[0].Status.World != 2 || got[0].Status.Ranks[0].Taken != 90 || got[0].ObservedAt == "" {
		t.Fatalf("streams shown %+v", got)
	}
	reading := func(epochs ...int64) loader.Status {
		st := loader.Status{World: len(epochs)}
		for r, e := range epochs {
			st.Ranks = append(st.Ranks, loader.RankStatus{Rank: r, Reading: []loader.SourceAt{{Source: "corpus", Epoch: e}}})
		}
		return st
	}
	store.WriterLockHolds()
	for _, st := range []loader.Status{reading(0, 0), reading(1, 0), reading(1, 1), reading(2, 1), reading(2, 2)} {
		if err := store.RecordAttemptStreams(ctx, launch.Attempt.ID, []data.AttemptStream{{Stream: "mix-1", Status: st}}); err != nil {
			t.Fatal(err)
		}
	}
	if holds, _ := store.WriterLockHolds(); len(holds) != 1 || holds[0].Count != 2 {
		t.Fatalf("writer lock taken %+v for five reports of which two reach a new epoch", holds)
	}
	events, err := store.ListEvents(ctx, EventFilter{Limit: 10000})
	if err != nil {
		t.Fatal(err)
	}
	var told []int64
	for _, e := range events {
		var p struct {
			Stream, Source string
			Epoch          int64
		}
		if e.EventType == "stream_epoch" && json.Unmarshal(e.Payload, &p) == nil && e.AggregateID == launch.Attempt.ID && p.Stream == "mix-1" && p.Source == "corpus" {
			told = append(told, p.Epoch)
		}
	}
	if len(told) != 2 || told[0] != 1 || told[1] != 2 {
		t.Fatalf("a source going on to another epoch told %v, want once at 1 and once at 2", told)
	}
	status, err := store.QueryProjectStatus(ctx, "streamed", TaskFilter{Names: []string{"train"}})
	if err != nil || len(status.Tasks) != 1 || len(status.Tasks[0].Executions) != 1 || status.Tasks[0].Executions[0].StreamEpochs != nil {
		t.Fatalf("an execution not started yet: %+v %v", status.Tasks, err)
	}
	if _, err := store.testExec(`UPDATE execution_requests SET state='started',started_at='now' WHERE id=$1`, launch.Execution.ID); err != nil {
		t.Fatal(err)
	}
	status, err = store.QueryProjectStatus(ctx, "streamed", TaskFilter{Names: []string{"train"}})
	if err != nil || len(status.Tasks) != 1 || status.Tasks[0].Executions[0].StreamEpochs["mix-1"]["corpus"] != 2 {
		t.Fatalf("a running execution whose stream repeats: %+v %v", status.Tasks, err)
	}
	withSources := reading(2, 2)
	withSources.Sources = []loader.SourceStatus{{Source: "corpus", Epoch: 2, Read: 90, EpochRecords: 42, Given: 9, Outputs: 9, Distinct: 42, PlannedEpochs: 23.8}}
	if err := store.RecordAttemptStreams(ctx, launch.Attempt.ID, []data.AttemptStream{{Stream: "mix-1", Status: withSources}}); err != nil {
		t.Fatal(err)
	}
	status, err = store.QueryProjectStatus(ctx, "streamed", TaskFilter{Names: []string{"train"}})
	if err != nil || len(status.Tasks[0].Executions[0].StreamSources["mix-1"]) != 1 || status.Tasks[0].Executions[0].StreamSources["mix-1"][0].PlannedEpochs != 23.8 {
		t.Fatalf("a running execution's sources: %+v %v", status.Tasks[0].Executions, err)
	}
	if _, err := store.testExec(`UPDATE execution_requests SET state='authorized',started_at=NULL WHERE id=$1`, launch.Execution.ID); err != nil {
		t.Fatal(err)
	}
	s := launch.Streams[0]
	src := s.Spec.Sources[0]
	if s.Spec.Planned != 1000 || s.Spec.Order != loader.LatestOrder {
		t.Fatalf("a run planned to take 1000 records reads %+v", s.Spec)
	}
	if s.Name != "mix-1" || s.Env != "KAIRO_STREAM_MIX_1" || s.Spec.Seed != 9 || s.Spec.Block != 64 || s.Spec.Epochs != 1 || len(s.Positions) != 0 ||
		src.Name != "corpus" || src.Format != "jsonl.zst" || src.Field != "text" || len(src.Files) != 1 || src.Files[0].URL != url || src.Files[0].Identified() {
		t.Fatalf("stream %+v", s)
	}
	var requests int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM resource_requests WHERE execution_id=$1 AND kind IN('cpu','ram')`, launch.Execution.ID).Scan(&requests); err != nil || requests != 0 {
		t.Fatalf("CPU or RAM requested %d times: %v", requests, err)
	}

	f, err := loader.Identify(strings.NewReader("whatever the file holds"), "part-0.jsonl.zst", loader.DefaultChunkBytes)
	if err != nil {
		t.Fatal(err)
	}
	f.URL = url
	if _, found, err := store.RawIdentity(ctx, "ctr", url); err != nil || found {
		t.Fatalf("an identity before any: %v %v", found, err)
	}
	if err := store.RawPlaced(ctx, "ctr", "", "", f); err != nil {
		t.Fatal(err)
	}
	if kept, found, err := store.RawIdentity(ctx, "ctr", url); err != nil || !found || kept.SHA256 != f.SHA256 || len(kept.Chunks) != 1 {
		t.Fatalf("identity %+v %v %v", kept, found, err)
	}
	changed := f
	changed.SHA256 = strings.Repeat("e", 64)
	if err := store.RawPlaced(ctx, "ctr", "", "", changed); !errors.Is(err, data.ErrRawChanged) {
		t.Fatalf("another identity of the URL: %v", err)
	}
	count := data.RecordsCount{URL: url, SHA256: f.SHA256, Format: "jsonl.zst", Field: "text", Records: 42}
	if err := store.RawRecords(ctx, "ctr", count); err != nil {
		t.Fatal(err)
	}
	plans, err := store.StreamPlans(ctx, v.Manifest)
	if err != nil || len(plans) != 1 || plans[0].Records != 1000 || len(plans[0].Sources) != 1 {
		t.Fatalf("plans %+v %v", plans, err)
	}
	if p := plans[0].Sources[0]; p.Source != "corpus" || p.Files != 1 || p.Counted != 1 || p.EpochRecords != 42 || p.EpochLimit != 1 || p.Read != 42 || p.Epochs != 1 {
		t.Fatalf("the corpus planned %+v", p)
	}
	if r := plans[0].Readable; r == nil || *r != 42 {
		t.Fatalf("1000 records asked of one epoch of 42: readable %v", r)
	}
	republished := v.Manifest
	republished.Tasks = slices.Clone(v.Manifest.Tasks)
	for i, task := range republished.Tasks {
		decls := slices.Clone(task.Execution.StreamDecls)
		for j, d := range decls {
			files := map[string][]orchestration.RawFile{}
			for raw, list := range d.Files {
				list = slices.Clone(list)
				for k := range list {
					list[k].SHA256 = strings.Repeat("f", 64)
				}
				files[raw] = list
			}
			decls[j].Files = files
		}
		republished.Tasks[i].Execution.StreamDecls = decls
	}
	if plans, err = store.StreamPlans(ctx, republished); err != nil || len(plans) != 1 || plans[0].Sources[0].Counted != 0 || plans[0].Sources[0].EpochRecords != 0 || plans[0].Readable != nil {
		t.Fatalf("a file published now with another sha256 than the one counted: %+v %v", plans, err)
	}
	wrong := count
	wrong.Records = 41
	if err := store.RawRecords(ctx, "ctr", wrong); !errors.Is(err, data.ErrRawChanged) {
		t.Fatalf("another record count: %v", err)
	}
	asText := count
	asText.Format, asText.Field = "text", ""
	if err := store.RawRecords(ctx, "ctr", asText); !errors.Is(err, data.ErrStreamReportRefused) {
		t.Fatalf("a count as no source reads it: %v", err)
	}
	other := f
	other.URL = "https://example.org/elsewhere"
	if err := store.RawPlaced(ctx, "ctr", "", "", other); !errors.Is(err, data.ErrStreamReportRefused) {
		t.Fatalf("a file of no stream leased there: %v", err)
	}
	if _, found, err := store.RawIdentity(ctx, "executor", url); err != nil || !found {
		t.Fatalf("asked by another executor of the node: %v %v", found, err)
	}
	if err := store.UpsertNode(ctx, Node{ID: "far", Name: "far", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "far-ctr", NodeID: "far", Kind: "incus", Attributes: json.RawMessage(`{"runtime":"incus"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.RawIdentity(ctx, "far-ctr", url); !errors.Is(err, data.ErrStreamReportRefused) {
		t.Fatalf("asked by an executor of a node leasing nothing reading it: %v", err)
	}
	if sources, err := store.RawSources(ctx, "ctr", url); err != nil || len(sources) != 0 {
		t.Fatalf("sources before another node keeps it: %+v %v", sources, err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "far-ctr", NodeID: "far", Kind: "incus", Attributes: json.RawMessage(`{"runtime":"incus","pack_addr":"far:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO raw_placements(store_id,root,sha256,executor_id,bytes,state,created_at,last_used_at) VALUES('far-v','/far',$1,'far-ctr',10,'ready','2026-11-26','2026-11-26')`, f.SHA256); err != nil {
		t.Fatal(err)
	}
	sources, err := store.RawSources(ctx, "ctr", url)
	if err != nil || len(sources) != 1 || sources[0].NodeID != "far" || sources[0].Addr != "far:7475" || sources[0].Token == "" {
		t.Fatalf("sources %+v %v", sources, err)
	}
	if read, err := store.AuthorizeRawRead(ctx, "far", f.SHA256, sources[0].Token); err != nil || read.StoreID != "far-v" || read.Root != "/far" {
		t.Fatalf("the read at far: %+v %v", read, err)
	}
	for _, c := range []struct{ node, sha, token string }{{"node", f.SHA256, sources[0].Token}, {"far", strings.Repeat("e", 64), sources[0].Token}, {"far", f.SHA256, "krr_other"}} {
		if _, err := store.AuthorizeRawRead(ctx, c.node, c.sha, c.token); !errors.Is(err, ErrNotFound) {
			t.Fatalf("a read at %s of %s with %s: %v", c.node, c.sha[:8], c.token, err)
		}
	}
	if _, err := store.testExec(`UPDATE raw_placements SET state='evicting' WHERE store_id='far-v'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AuthorizeRawRead(ctx, "far", f.SHA256, sources[0].Token); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a read of a file being evicted: %v", err)
	}
	if _, err := store.testExec(`DELETE FROM raw_placements WHERE store_id='far-v'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RawSources(ctx, "far-ctr", url); !errors.Is(err, data.ErrStreamReportRefused) {
		t.Fatalf("sources for a node leasing nothing reading it: %v", err)
	}
	streams, err := data.LaunchStreamsTx(ctx, store.db, launch.Execution.ID)
	if err != nil {
		t.Fatal(err)
	}
	got := streams[0].Spec.Sources[0]
	recordsKey, _ := loader.RecordsKey(f.SHA256, got.Format, got.Field, got.Files[0].Name)
	if !got.Files[0].Identified() || got.Files[0].SHA256 != f.SHA256 || len(got.Files[0].Chunks) != 1 || got.Records[recordsKey] != 42 {
		t.Fatalf("the next launch's source %+v", got)
	}

	decls, err := data.ExecutionStreamsTx(ctx, store.db, launch.Execution.ID)
	if err != nil || len(decls) != 1 {
		t.Fatalf("decls %+v %v", decls, err)
	}
	for _, bad := range []string{
		`{"continuation_ref":"ckpt-1"}`,
		`{"continuation_ref":"ckpt-1","streams":{"other":{"world":1,"order":1,"positions":[{"rank":0,"record":5,"sub":0}]}}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":1,"order":1,"positions":[{"rank":1,"record":5}]}}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":2,"order":1,"positions":[{"rank":0,"record":5},{"rank":0,"record":6}]}}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":2,"order":1,"positions":[{"rank":0,"record":5}]}}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":1,"order":1,"positions":[{"rank":0,"record":-1}]}}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":1,"order":2,"positions":[{"rank":0,"record":5}]}}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":1,"order":1,"positions":[{"rank":0,"record":5,"sub":4294967296}]}}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":[{"rank":0,"record":5}]}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":1,"order":1,"positions":[{}]}}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":1,"order":1,"positions":[{"rank":0,"record":5}]}}}`,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"order":1,"positions":[{"rank":0,"record":5,"sub":0}]}}}`,
	} {
		if err := data.CheckStreamPositionsTx(ctx, store.db, launch.Execution.ID, []byte(bad)); !errors.Is(err, data.ErrStreamPositions) {
			t.Fatalf("%s: %v", bad, err)
		}
	}
	good := `{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":2,"order":1,"positions":[{"rank":1,"record":4,"sub":0},{"rank":0,"record":5,"sub":1}]}}}`
	if err := data.CheckStreamPositionsTx(ctx, store.db, launch.Execution.ID, []byte(good)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,payload_json,created_at,updated_at)
		VALUES('cmd_1',$1,$2,$3,$4,'suspend','scope_pause','test','checkpointed',$5,'2026-11-25T00:00:00Z','2026-11-25T00:00:00Z')`,
		launch.Execution.ID, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, good); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`INSERT INTO command_acks(command_id,attempt_id,coordination_epoch,phase,payload_json,created_at)
		VALUES('cmd_1',$1,$2,'checkpointed',$3,'2026-11-25T00:00:01Z')`, launch.Attempt.ID, launch.Lease.CoordinationEpoch,
		`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":2,"order":1,"positions":[{"rank":0,"record":99},{"rank":1,"record":99}]}}}`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE execution_requests SET input_continuation_ref='ckpt-1' WHERE id=$1`, launch.Execution.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := data.LaunchStreamsTx(ctx, store.db, launch.Execution.ID); !errors.Is(err, data.ErrStreamPositions) {
		t.Fatalf("a continuation without its checkpoint's command: %v", err)
	}
	if _, err := store.testExec(`UPDATE execution_requests SET input_checkpoint_command_id='cmd_1' WHERE id=$1`, launch.Execution.ID); err != nil {
		t.Fatal(err)
	}
	streams, err = data.LaunchStreamsTx(ctx, store.db, launch.Execution.ID)
	if err != nil || len(streams[0].Positions) != 2 || streams[0].World != 2 {
		t.Fatalf("continuation streams %+v %v", streams, err)
	}
	got0 := streams[0].Positions
	if !(got0[0] == (loader.Position{Rank: 1, Record: 4}) && got0[1] == (loader.Position{Rank: 0, Record: 5, Sub: 1})) {
		t.Fatalf("positions %+v", got0)
	}

	addTestDisk(t, store, "node", "D:")
	declareTestStore(t, store, machine.Store{ID: "vol", Class: machine.StoreVolatile, Node: "node", Executor: "ctr", Root: "D:/kairo-vol", Filesystem: "D:"},
		machine.Store{ID: "node-scratch", Class: machine.StoreVolatile, Node: "node", Root: "/scratch-node/kairo", Filesystem: "/scratch-node"})
	if err := store.RawPlaced(ctx, "ctr", "vol", "D:/kairo-vol", f); err != nil {
		t.Fatal(err)
	}
	if err := store.RawPlaced(ctx, "ctr", "", "", f); err != nil {
		t.Fatalf("identity only: %v", err)
	}
	if err := store.RawPlaced(ctx, "ctr", "vol", "D:/kairo-vol", changed); !errors.Is(err, data.ErrRawChanged) {
		t.Fatalf("another identity placed: %v", err)
	}
	if err := store.RawPlaced(ctx, "ctr", "vol", "D:/kairo-vol", other); !errors.Is(err, data.ErrStreamReportRefused) {
		t.Fatalf("a file of no leased stream placed: %v", err)
	}
	if err := store.RawPlaced(ctx, "ctr", "none", "D:/x", f); !errors.Is(err, data.ErrStreamReportRefused) {
		t.Fatalf("placed on a store not served: %v", err)
	}
	totalBytes, freeBytes := int64(100<<30), int64(1<<20)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "vol", ExecutorID: "ctr", Root: "D:/kairo-vol", Usable: true, FreeBytes: &freeBytes, TotalBytes: &totalBytes}); err != nil {
		t.Fatal(err)
	}
	evictions, err := store.EvictionsToMake(ctx, "ctr", nil)
	if err != nil || len(evictions) != 0 {
		t.Fatalf("a raw file declared by its URL alone evicted under the execution streaming it: %+v %v", evictions, err)
	}
	for node, pinned := range map[string]bool{"node": true, "far": false} {
		if why, err := data.RawPinnedOnNodeTx(ctx, store.db, f.SHA256, node); err != nil || (why != "") != pinned {
			t.Fatalf("a raw file declared by its URL alone pinned on %s: %q %v", node, why, err)
		}
	}
	if _, err := store.testExec(`UPDATE execution_requests SET state='terminal' WHERE id=$1`, launch.Execution.ID); err != nil {
		t.Fatal(err)
	}
	evictions, err = store.EvictionsToMake(ctx, "ctr", nil)
	if err != nil || len(evictions) != 1 || evictions[0].Kind != data.EvictRaw || evictions[0].ObjectID != f.SHA256 {
		t.Fatalf("evictions %+v %v", evictions, err)
	}
	if err := store.SettleEviction(ctx, data.EvictionSettled{ObjectID: f.SHA256, Kind: data.EvictRaw, StoreID: "vol", ExecutorID: "ctr", Reason: "not evicted: raw file is held by 1 attempts"}); err != nil {
		t.Fatal(err)
	}
	if evictions, err = store.EvictionsToMake(ctx, "ctr", nil); err != nil || len(evictions) != 0 {
		t.Fatalf("a raw file kept lately ordered again: %+v %v", evictions, err)
	}
	if _, err := store.testExec(`UPDATE raw_placements SET kept_at='2000-01-01T00:00:00Z'`); err != nil {
		t.Fatal(err)
	}
	if evictions, err = store.EvictionsToMake(ctx, "ctr", nil); err != nil || len(evictions) != 1 {
		t.Fatalf("a raw file kept long ago: %+v %v", evictions, err)
	}
	if err := store.SettleEviction(ctx, data.EvictionSettled{ObjectID: f.SHA256, Kind: data.EvictRaw, StoreID: "vol", ExecutorID: "ctr", Evicted: true}); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM raw_placements`).Scan(&left); err != nil || left != 0 {
		t.Fatalf("placements left %d %v", left, err)
	}

	if _, err := store.testExec(`UPDATE execution_requests SET state='authorized' WHERE id=$1`, launch.Execution.ID); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "node", "E:")
	declareTestStore(t, store, machine.Store{ID: "vol", Class: machine.StoreVolatile, Node: "node", Executor: "ctr", Root: "E:/_kairo-vol", Filesystem: "E:", MovedFrom: "D:/kairo-vol"},
		machine.Store{ID: "node-scratch", Class: machine.StoreVolatile, Node: "node", Root: "/scratch-node/kairo", Filesystem: "/scratch-node"})
	if err := store.RawPlaced(ctx, "ctr", "vol", "D:/kairo-vol", f); err != nil {
		t.Fatalf("placed where a store being moved is: %v", err)
	}
	if err := store.RawPlaced(ctx, "ctr", "vol", "C:/elsewhere", f); !errors.Is(err, data.ErrStreamReportRefused) {
		t.Fatalf("placed at neither root: %v", err)
	}
}
