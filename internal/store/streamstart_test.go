package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"kairo/internal/id"
	"kairo/internal/loader"
	"kairo/internal/orchestration"
	"kairo/internal/store/data"
)

func TestABranchStartsItsStreamWhereTheTrunksCheckpointLeftIt(t *testing.T) {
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
	if err := store.RecordObservation(ctx, Observation{ResourceID: "ram", ObservedAt: observed.Format(time.RFC3339Nano), ValidUntil: observed.Add(time.Hour).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	const url = "https://example.org/corpus/part-0.jsonl.zst"
	head := func(seed int) string {
		return "schema_version = 1\n[project]\nname = \"streamed\"\n[images.py]\nref = \"python:3.12\"\n" +
			"[raws.corpus]\nurls = [\"" + url + "\"]\n" +
			fmt.Sprintf("[streams.mix-1]\nsources = [ { raw = \"corpus\", format = \"jsonl.zst\", field = \"text\" } ]\nshuffle = { seed = %d, block = 64 }\n", seed)
	}
	task := func(name, extra string) string {
		return "[[tasks]]\nname = \"" + name + "\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"python\", \"-V\"]\ncwd = \"/\"\nimage = \"py\"\nstreams = [\"mix-1\"]\n" +
			extra + "[tasks.execution.executor]\nlabels = { environment = \"wsl2\" }\n"
	}
	branch := func(name string) string {
		return task(name, "stream_starts = { mix-1 = \"TRUNK\" }\n[[tasks.execution.inputs]]\nname = \"TRUNK\"\ntask = \"trunk\"\ncheckpoint = \"latest\"\n")
	}
	apply := func(body string) {
		t.Helper()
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
	}
	apply(head(9) + task("trunk", ""))
	reservation, err := store.ReserveNext(ctx, "ctr")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	trunk, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	var projectID string
	if err := store.db.QueryRowContext(ctx, `SELECT project_scope_id FROM execution_requests WHERE id=$1`, trunk.Execution.ID).Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	checkpoint := func(seq int, payload string) string {
		t.Helper()
		command := id.New("cmd")
		if _, err := store.testExec(`INSERT INTO commands(id,execution_id,attempt_id,lease_id,coordination_epoch,kind,origin,reason,state,payload_json,created_at,updated_at)
			VALUES($1,$2,$3,$4,$5,'checkpoint','operator_checkpoint','test','checkpointed',$6,$7,$7)`,
			command, trunk.Execution.ID, trunk.Attempt.ID, trunk.Lease.ID, trunk.Lease.CoordinationEpoch, payload, now()); err != nil {
			t.Fatal(err)
		}
		object := fmt.Sprintf("obj_t%d", seq)
		insertPacked(t, store, object, "ctr", "node-scratch", "/scratch-node/kairo", strings.Repeat("ab", 32))
		if _, err := store.testExec(`UPDATE data_objects SET kind='run-snapshot',source_id=$2,project_scope_id=$3,present_listed=true,checkpoint_command_id=$4 WHERE id=$1`,
			object, fmt.Sprintf("%s~%d", trunk.RunID, seq), projectID, command); err != nil {
			t.Fatal(err)
		}
		return command
	}
	at := fmt.Sprintf(`{"continuation_ref":"ckpt-1","streams":{"mix-1":{"world":2,"order":%d,"positions":[{"rank":1,"record":4,"sub":0},{"rank":0,"record":5,"sub":1}]}}}`, loader.OrderVersion)
	first := checkpoint(1, at)
	executionOf := func(name string) string {
		t.Helper()
		var execution string
		if err := store.db.QueryRowContext(ctx, `SELECT o.execution_id FROM orchestration_task_executions o JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id
			WHERE t.name=$1 ORDER BY o.execution_id LIMIT 1`, name).Scan(&execution); err != nil {
			t.Fatalf("the execution of %s: %v", name, err)
		}
		return execution
	}
	blocked := func(name, want string) {
		t.Helper()
		var state, result string
		if err := store.db.QueryRowContext(ctx, `SELECT state,COALESCE(result_json,'') FROM orchestration_tasks WHERE name=$1`, name).Scan(&state, &result); err != nil {
			t.Fatal(err)
		}
		if state != "blocked" || !strings.Contains(result, want) {
			t.Fatalf("%s: %s %s, want blocked for %q", name, state, result, want)
		}
	}

	apply(head(9) + task("trunk", "") + branch("branch"))
	execution := executionOf("branch")
	decls, err := data.ExecutionStreamsTx(ctx, store.db, execution)
	if err != nil || len(decls) != 1 {
		t.Fatalf("decls %+v %v", decls, err)
	}
	read, err := data.ExecutionStreamsTx(ctx, store.db, trunk.Execution.ID)
	if err != nil || len(read) != 1 {
		t.Fatalf("the trunk's decls %+v %v", read, err)
	}
	if decls[0].StartCheckpoint != first || decls[0].Order != max(read[0].Order, loader.FileOrder) {
		t.Fatalf("the branch's stream %+v, the trunk's order %d", decls[0], read[0].Order)
	}
	streams, err := data.LaunchStreamsTx(ctx, store.db, execution)
	if err != nil || len(streams) != 1 || streams[0].World != 2 || len(streams[0].Positions) != 2 {
		t.Fatalf("the branch's streams at launch %+v %v", streams, err)
	}
	if got := streams[0].Positions; got[0] != (loader.Position{Rank: 1, Record: 4}) || got[1] != (loader.Position{Rank: 0, Record: 5, Sub: 1}) {
		t.Fatalf("positions %+v", got)
	}
	if streams, err := data.LaunchStreamsTx(ctx, store.db, trunk.Execution.ID); err != nil || len(streams[0].Positions) != 0 {
		t.Fatalf("the trunk itself starts %+v %v", streams, err)
	}
	detail, err := store.GetTaskDetail(ctx, "streamed", "branch")
	if err != nil || len(detail.Executions) != 1 {
		t.Fatalf("detail %+v %v", detail.Executions, err)
	}
	if got := detail.Executions[0].StreamStarts; len(got) != 1 || got[0].Stream != "mix-1" || got[0].Task != "trunk" || got[0].Checkpoint != first || got[0].World != 2 || len(got[0].Positions) != 2 || got[0].Problem != "" {
		t.Fatalf("where the branch's stream starts, as shown: %+v", got)
	}

	if _, err := store.testExec(`UPDATE execution_requests SET streams_json=replace(streams_json,'"seed":9','"seed":10') WHERE id=$1`, trunk.Execution.ID); err != nil {
		t.Fatal(err)
	}
	apply(head(9) + task("trunk", "") + branch("branch") + branch("reseeded"))
	blocked("reseeded", "declared otherwise")
	if _, err := store.testExec(`UPDATE execution_requests SET streams_json=replace(streams_json,'"seed":10','"seed":9') WHERE id=$1`, trunk.Execution.ID); err != nil {
		t.Fatal(err)
	}

	checkpoint(2, `{"continuation_ref":"ckpt-2"}`)
	apply(head(9) + task("trunk", "") + branch("branch") + branch("reseeded") + branch("late"))
	blocked("late", "says nothing of stream mix-1")
}
