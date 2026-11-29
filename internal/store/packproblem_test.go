package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/data"
)

// Why an object is not packed yet, as the executor to pack it says, shows in
// kairo data list and in the wait of a task reading it on another node, and
// is gone once it is packed (issue #53: a 0.3 MB import waited for a 12 GiB
// reserve and only the agent's log said so). Another executor's word does
// not count.
func TestWhyAnObjectIsNotPackedShows(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	if err := store.UpsertNode(ctx, Node{ID: "node2", Name: "node2", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "exec2", NodeID: "node2", Kind: "linux", Attributes: json.RawMessage(`{"environment":"linux"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "node2", "/")
	spec := storesSpec(
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "win-exec", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "n2-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo-store", Filesystem: "/"},
	)
	spec.Nodes = append(spec.Nodes, machine.Node{ID: "node2"})
	if _, err := store.ApplyMachines(ctx, spec, false); err != nil {
		t.Fatal(err)
	}
	imported, err := store.ImportData(ctx, data.ImportRequest{Project: "imp", Node: "node", Paths: []string{"D:/data/small"}, Name: "small"})
	if err != nil {
		t.Fatal(err)
	}
	objectID := imported[0].ObjectID
	reader := schedulerExecutionSpec("reader")
	reader.Scope.Project = "imp"
	reader.ExecutorSelector = json.RawMessage(`{"labels":{"environment":"linux"},"node":"node2"}`)
	reader.Exclusive, reader.Checkpointable, reader.Preemptible = []ExclusiveRequest{}, false, false
	reader.Inputs = []datainput.Input{{Name: "data", Data: "small"}}
	execution, _, err := store.SubmitExecution(ctx, reader)
	if err != nil {
		t.Fatal(err)
	}
	declared, err := data.DeclaredStores(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	wait := func() string {
		t.Helper()
		why, err := data.InputsWaitTx(ctx, store.db, declared, execution.ProjectScopeID, string(reader.ExecutorSelector), `[{"name":"data","data":"small"}]`)
		if err != nil {
			t.Fatal(err)
		}
		return why
	}
	listed := func() *string {
		t.Helper()
		objects, err := store.DataObjects(ctx, data.DataObjectFilter{Project: "imp", Kind: data.ObjectImport})
		if err != nil || len(objects) != 1 {
			t.Fatalf("listed %+v %v", objects, err)
		}
		return objects[0].PackProblem
	}
	if why := wait(); !strings.Contains(why, "brought to node2 once packed)") || listed() != nil {
		t.Fatalf("before anything was said: %q %v", why, listed())
	}
	problem := "not packed: 8960638976 bytes free on d-scratch, 323376 to pack, 12884901888 to leave free"
	if err := store.RecordPackProblem(ctx, "exec2", objectID, "not its to say"); err != nil {
		t.Fatal(err)
	}
	if p := listed(); p != nil {
		t.Fatalf("another executor's word kept: %q", *p)
	}
	if err := store.RecordPackProblem(ctx, "win-exec", objectID, problem); err != nil {
		t.Fatal(err)
	}
	if p := listed(); p == nil || *p != problem {
		t.Fatalf("listed problem %v", p)
	}
	if why := wait(); !strings.Contains(why, "once packed; not packed yet: "+problem) {
		t.Fatalf("wait: %q", why)
	}
	sha := strings.Repeat("ab", 32)
	if err := store.RecordPack(ctx, data.PackMade{ObjectID: objectID, ExecutorID: "win-exec", PackPath: "D:/kairo/packs/" + objectID + ".tar.zst",
		ManifestPath: "D:/kairo/packs/" + objectID + ".tar.zst.files.tsv", PackBytes: 100, ContentBytes: 300, Files: 3, PackSHA256: sha, ManifestSHA256: sha}); err != nil {
		t.Fatal(err)
	}
	if p := listed(); p != nil {
		t.Fatalf("a problem left once packed: %q", *p)
	}
}
