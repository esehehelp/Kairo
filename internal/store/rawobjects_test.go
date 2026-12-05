package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/orchestration"
	"kairo/internal/store/data"
)

func TestAStreamReadsTheFilesOfAProjectsDataObject(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	for _, e := range []Executor{
		{ID: "win-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true},
		{ID: "ctr", NodeID: "node", Kind: "incus", Attributes: json.RawMessage(`{"environment":"wsl2","runtime":"incus","pack_addr":"192.0.2.1:7475"}`), Enabled: true},
	} {
		if err := store.UpsertExecutor(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.UpsertNode(ctx, Node{ID: "node2", Name: "node2", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "ctr2", NodeID: "node2", Kind: "incus", Attributes: json.RawMessage(`{"environment":"wsl2","runtime":"incus","pack_addr":"192.0.2.2:7475"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	addTestDisk(t, store, "node2", "/")
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: "ram", NodeID: "node", ProviderID: "gpu-provider", Kind: "ram", StableIdentity: "physical-memory", Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	total, free := int64(64<<30), int64(40<<30)
	observed := time.Now().UTC()
	if err := store.RecordObservation(ctx, Observation{ResourceID: "ram", ObservedAt: observed.Format(time.RFC3339Nano), ValidUntil: observed.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "win-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "b-scratch", Class: machine.StoreVolatile, Node: "node2", Root: "/srv/kairo", Filesystem: "/"},
	)
	head := "schema_version = 1\n[project]\nname = \"objs\"\n[images.py]\nref = \"python:3.12\"\n"
	if _, err := store.ApplyProject(ctx, projectSpec(t, head+"[[tasks]]\nname = \"noop\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"true\"]\ncwd = \"/work\"\n")); err != nil {
		t.Fatal(err)
	}
	imported, err := store.ImportData(ctx, data.ImportRequest{Project: "objs", Node: "node", Paths: []string{"D:/data/fineweb"}, Name: "corpus-v7/fineweb"})
	if err != nil || len(imported) != 1 {
		t.Fatalf("import %+v %v", imported, err)
	}
	objectID := imported[0].ObjectID
	if _, err := store.ObjectFileList(ctx, "objs", "corpus-v7/fineweb", ""); !errors.Is(err, data.ErrObjectFilesRefused) {
		t.Fatalf("an object not packed yet: %v", err)
	}
	packer := imported[0].ExecutorID
	orders, err := store.PacksToMake(ctx, packer)
	if err != nil || len(orders) != 1 || orders[0].ObjectID != objectID {
		t.Fatalf("pack orders %+v %v", orders, err)
	}
	shaA, shaB := strings.Repeat("ab", 32), strings.Repeat("cd", 32)
	list := "path\tbytes\tsha256\tmtime_ns\npart-00000.jsonl.zst\t100\t" + shaA + "\t1\nsub/part-00001.jsonl.zst\t200\t" + shaB + "\t1\n"
	sum := sha256.Sum256([]byte(list))
	if err := store.RecordPack(ctx, data.PackMade{ObjectID: objectID, ExecutorID: packer, PackPath: "D:/kairo/packs/" + objectID + ".tar.zst",
		ManifestPath: "D:/kairo/packs/" + objectID + ".tar.zst.files.tsv", PackBytes: 150, ContentBytes: 300, Files: 2, PackSHA256: strings.Repeat("ef", 32), ManifestSHA256: hex.EncodeToString(sum[:])}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ObjectFileList(ctx, "objs", "corpus-v7/fineweb", ""); !errors.Is(err, data.ErrObjectFilesRefused) {
		t.Fatalf("an object with no durable copy: %v", err)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,path,manifest_path,created_at,updated_at,verified_at)
		VALUES($1,'e-durable','win-exec','E:/kairo','202612','verified','E:/kairo/objects/202612/x.tar.zst','E:/kairo/objects/202612/x.tar.zst.files.tsv',$2,$2,$2)`, objectID, now()); err != nil {
		t.Fatal(err)
	}
	reading, err := store.ObjectFileList(ctx, "objs", "corpus-v7/fineweb", "")
	if err != nil || reading.ObjectID != objectID || reading.Reading == "" || len(reading.Files) != 0 {
		t.Fatalf("asked first: %+v %v", reading, err)
	}
	copies, err := store.CopiesToMake(ctx, "win-exec")
	if err != nil {
		t.Fatal(err)
	}
	asked := false
	for _, o := range copies {
		asked = asked || o.ObjectID == objectID && o.ListOnly && o.SendList && o.StoreID == "e-durable" && o.Month == "202612"
	}
	if !asked {
		t.Fatalf("the file list not asked of the copy's executor: %+v", copies)
	}
	if err := store.KeepIdentity(ctx, "win-exec", objectID, "e-durable", list+"x"); !errors.Is(err, data.ErrIdentityRefused) {
		t.Fatalf("a list other than the pack's: %v", err)
	}
	if err := store.KeepIdentity(ctx, "win-exec", objectID, "e-durable", list); err != nil {
		t.Fatal(err)
	}
	listed, err := store.ObjectFileList(ctx, "objs", "", objectID)
	if err != nil || listed.Reading != "" || len(listed.Files) != 2 || listed.Files[1] != (data.ObjectFile{Path: "sub/part-00001.jsonl.zst", Bytes: 200, SHA256: shaB}) {
		t.Fatalf("listed %+v %v", listed, err)
	}
	if copies, err = store.CopiesToMake(ctx, "win-exec"); err != nil {
		t.Fatal(err)
	}
	for _, o := range copies {
		if o.ListOnly {
			t.Fatalf("asked again: %+v", o)
		}
	}

	body := head + "[raws.fineweb]\ndata = \"corpus-v7/fineweb\"\nfiles = [\"part-*\", \"sub/*\"]\n" +
		"[streams.mix]\nsources = [ { raw = \"fineweb\", format = \"jsonl\", field = \"text\" } ]\nepochs = 1\n" +
		"[[tasks]]\nname = \"train\"\nqueue = \"q\"\ndepends_on = []\npolicy = \"RunToCompletion@v1\"\n[tasks.execution]\nschema_version = 2\nargv = [\"python\", \"-V\"]\ncwd = \"/\"\nimage = \"py\"\nstreams = [\"mix\"]\n" +
		"[tasks.execution.capacity]\nram_bytes = 1073741824\n[tasks.execution.executor]\nlabels = { environment = \"wsl2\" }\n"
	files := []orchestration.RawFile{
		{Name: "part-00000.jsonl.zst", URL: orchestration.ObjectFileURL(objectID, "part-00000.jsonl.zst"), Size: 100, SHA256: shaA, SizeKnown: true},
		{Name: "sub/part-00001.jsonl.zst", URL: orchestration.ObjectFileURL(objectID, "sub/part-00001.jsonl.zst"), Size: 200, SHA256: shaB, SizeKnown: true},
	}
	apply := func(files []orchestration.RawFile) error {
		m, err := orchestration.Decode([]byte(body))
		if err != nil {
			t.Fatal(err)
		}
		m.RawFiles = map[string][]orchestration.RawFile{"fineweb": files}
		m.ImagePins = map[string]string{"py": testImagePin}
		v, err := orchestration.Normalize(m)
		if err != nil {
			return err
		}
		_, err = store.ApplyProject(ctx, v)
		return err
	}
	forged := append([]orchestration.RawFile(nil), files...)
	forged[0].Size = 101
	if err := apply(forged); !errors.Is(err, data.ErrObjectFilesRefused) {
		t.Fatalf("a file list not the object's: %v", err)
	}
	if err := apply(files); err != nil {
		t.Fatal(err)
	}
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	diskTotal, diskFree := int64(1000<<30), int64(500<<30)
	seen := time.Now().UTC()
	if err := store.RecordObservation(ctx, Observation{ResourceID: "node-disk-D:", ObservedAt: seen.Format(time.RFC3339Nano), ValidUntil: seen.Add(time.Hour).Format(time.RFC3339Nano), TotalBytes: &diskTotal, FreeBytes: &diskFree}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-scratch", ExecutorID: "ctr", Root: "D:/kairo", Usable: true, TotalBytes: &diskTotal, FreeBytes: &diskFree}); err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "ctr")
	if err != nil || reservation == nil {
		var why string
		_ = store.db.QueryRow(`SELECT string_agg(reason_code||': '||detail_json, '; ') FROM admission_waits`).Scan(&why)
		t.Fatalf("reserve: %+v %v (%s)", reservation, err, why)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	src := launch.Streams[0].Spec.Sources[0]
	if len(src.Files) != 2 || src.Files[0].URL != files[0].URL || src.Files[0].PublishedSHA256 != shaA || src.Files[0].PublishedSize == nil || *src.Files[0].PublishedSize != 100 {
		t.Fatalf("launched with %+v", src.Files)
	}

	url := files[1].URL
	if _, err := store.ObjectFileSources(ctx, "ctr2", url); !errors.Is(err, data.ErrStreamReportRefused) {
		t.Fatalf("asked by a node reading no such stream: %v", err)
	}
	waiting, err := store.ObjectFileSources(ctx, "ctr", url)
	if err != nil || waiting.Local != nil || len(waiting.Peers) != 0 || !strings.Contains(waiting.Wait, "being brought") {
		t.Fatalf("on no node: %+v %v", waiting, err)
	}
	var placedOn string
	if err := store.db.QueryRow(`SELECT store_id FROM object_placements WHERE object_id=$1 AND state='fetching'`, objectID).Scan(&placedOn); err != nil || placedOn != "d-scratch" {
		t.Fatalf("not brought to the asking node: %q %v", placedOn, err)
	}
	if _, err := store.testExec(`UPDATE object_placements SET state='ready' WHERE object_id=$1`, objectID); err != nil {
		t.Fatal(err)
	}
	local, err := store.ObjectFileSources(ctx, "ctr", url)
	if err != nil || local.Local == nil || local.Local.StoreID != "d-scratch" || local.Local.Root != "D:/kairo" || len(local.Peers) != 0 || local.Wait != "" {
		t.Fatalf("placed on its node: %+v %v", local, err)
	}
	if _, err := store.testExec(`UPDATE object_placements SET executor_id='ctr2',store_id='b-scratch',root='/srv/kairo',path='/srv/kairo/inputs/'||object_id WHERE object_id=$1`, objectID); err != nil {
		t.Fatal(err)
	}
	peers, err := store.ObjectFileSources(ctx, "ctr", url)
	if err != nil || peers.Local != nil || len(peers.Peers) != 1 || peers.Peers[0].NodeID != "node2" || peers.Peers[0].Addr != "192.0.2.2:7475" || peers.Peers[0].Token == "" {
		t.Fatalf("placed on another node: %+v %v", peers, err)
	}
	token := peers.Peers[0].Token
	read, err := store.AuthorizeObjectRead(ctx, "node2", objectID, "sub/part-00001.jsonl.zst", token)
	if err != nil || read.StoreID != "b-scratch" || read.Root != "/srv/kairo" || read.Dir != "/srv/kairo/inputs/"+objectID {
		t.Fatalf("read %+v %v", read, err)
	}
	for _, c := range []struct{ node, path, token string }{{"node", "sub/part-00001.jsonl.zst", token}, {"node2", "part-00000.jsonl.zst", token}, {"node2", "sub/part-00001.jsonl.zst", "kor_forged"}} {
		if _, err := store.AuthorizeObjectRead(ctx, c.node, objectID, c.path, c.token); !errors.Is(err, ErrNotFound) {
			t.Fatalf("%+v taken: %v", c, err)
		}
	}
}
