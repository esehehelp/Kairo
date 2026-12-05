package executor

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

type fakeCopies struct {
	*fakePacks
	cmu     sync.Mutex
	copies  []store.CopyOrder
	copied  []store.CopyMade
	token   string
	readFor store.PackRead
	reads   int
}

func (f *fakeCopies) CopiesToMake(context.Context, string) ([]store.CopyOrder, error) {
	f.cmu.Lock()
	defer f.cmu.Unlock()
	return append([]store.CopyOrder(nil), f.copies...), nil
}

func (f *fakeCopies) RecordCopy(_ context.Context, made store.CopyMade) error {
	f.cmu.Lock()
	defer f.cmu.Unlock()
	f.copied = append(f.copied, made)
	return nil
}

func (f *fakeCopies) AuthorizePackRead(_ context.Context, nodeID, objectID, token string) (store.PackRead, error) {
	f.cmu.Lock()
	defer f.cmu.Unlock()
	f.reads++
	if nodeID != "node" || objectID != "obj_1" || token == "" || token != f.token {
		return store.PackRead{}, store.ErrNotFound
	}
	return f.readFor, nil
}

func newFakeCopies() *fakeCopies {
	return &fakeCopies{fakePacks: &fakePacks{fakeOutputs: &fakeOutputs{fakeScratch: &fakeScratch{fakeStores: &fakeStores{}}}}}
}

func packed(t *testing.T, root string) packResult {
	t.Helper()
	ctx := context.Background()
	dir, err := (localStoreFS{}).CreateKind(ctx, root, kindOutput, "exe_1")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "weights.bin"), bytes.Repeat([]byte{1, 2, 3, 4, 5}, 400000), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "log.txt"), []byte(strings.Repeat("step ok\n", 5000)), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := (localStoreFS{}).Pack(ctx, root, kindOutput, "exe_1", "obj_1")
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func orderFor(res packResult, durable string, source store.CopySource) store.CopyOrder {
	return store.CopyOrder{ObjectID: "obj_1", StoreID: "e-durable", Root: durable, Month: "202611", PackBytes: res.packBytes,
		PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash, Source: source}
}

func TestCopyToTheDurableStoreLocally(t *testing.T) {
	base := t.TempDir()
	volatile, durable := filepath.Join(base, "volatile"), filepath.Join(base, "durable")
	res := packed(t, volatile)
	fake := newFakeCopies()
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: volatile}, fs: localStoreFS{}, usable: true},
		{decl: machine.Store{ID: "e-durable", Class: machine.StoreDurable, Root: durable}, fs: localStoreFS{}, usable: true},
	}
	if err := os.MkdirAll(durable, 0o755); err != nil {
		t.Fatal(err)
	}
	bad := orderFor(res, durable, store.CopySource{Local: true, StoreID: "c-scratch", Root: volatile})
	bad.PackSHA256 = strings.Repeat("0", 64)
	fake.copies = []store.CopyOrder{bad}
	e.storeWork().copyDue(context.Background())
	dir := filepath.Join(durable, objectsDirName, "202611")
	if len(fake.copied) != 0 || !strings.Contains(logs.String(), "the copy read back does not match the pack") {
		t.Fatalf("a mismatching copy was recorded: %+v\n%s", fake.copied, logs.String())
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "*")); len(left) != 0 {
		t.Fatalf("left on the durable store: %v", left)
	}

	fake.copies = []store.CopyOrder{orderFor(res, durable, store.CopySource{Local: true, StoreID: "c-scratch", Root: volatile})}
	e.storeWork().copyDue(context.Background())
	want := store.CopyMade{ObjectID: "obj_1", StoreID: "e-durable", ExecutorID: "exec", Path: filepath.Join(dir, "obj_1.tar.zst"),
		ManifestPath: filepath.Join(dir, "obj_1.tar.zst.files.tsv"), Bytes: res.packBytes, SHA256: res.packSHA256, ManifestSHA256: res.manifestHash}
	if len(fake.copied) != 1 || fake.copied[0] != want {
		t.Fatalf("copied %+v, want %+v\n%s", fake.copied, want, logs.String())
	}
	if got := sha256File(t, want.Path); got != res.packSHA256 {
		t.Fatalf("the copy's sha256 %s", got)
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "*"+partialSuffix)); len(left) != 0 {
		t.Fatalf("partial files left: %v", left)
	}
	e.storeWork().copyDue(context.Background())
	if len(fake.copied) != 2 || fake.copied[1] != want {
		t.Fatalf("copied again %+v", fake.copied)
	}
}

func TestCopyFetchesFromThePacksAgent(t *testing.T) {
	base := t.TempDir()
	volatile, durable := filepath.Join(base, "volatile"), filepath.Join(base, "durable")
	res := packed(t, volatile)
	if err := os.MkdirAll(durable, 0o755); err != nil {
		t.Fatal(err)
	}
	fake := newFakeCopies()
	fake.token, fake.readFor = "kairo_pack_secret", store.PackRead{StoreID: "c-scratch", Root: volatile}
	var serverLogs, logs bytes.Buffer
	source := storesExecutor(t, fake, &serverLogs)
	source.storeWork().stores = []servedStore{{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: volatile}, fs: localStoreFS{}, usable: true}}
	server := httptest.NewTLSServer(&PackServer{Store: fake, NodeID: "node", Executors: []*Local{source}, Logger: source.Logger})
	defer server.Close()
	addr := strings.TrimPrefix(server.URL, "https://")

	e := storesExecutor(t, fake, &logs)
	e.PackClient = server.Client()
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "e-durable", Class: machine.StoreDurable, Root: durable}, fs: localStoreFS{}, usable: true}}
	order := orderFor(res, durable, store.CopySource{StoreID: "c-scratch", Root: volatile, Addr: addr, Token: "kairo_pack_wrong"})

	fake.copies = []store.CopyOrder{order}
	e.storeWork().copyDue(context.Background())
	if len(fake.copied) != 0 || !strings.Contains(logs.String(), "403 Forbidden") {
		t.Fatalf("copied with a wrong token: %+v\n%s", fake.copied, logs.String())
	}

	dir := filepath.Join(durable, objectsDirName, "202611")
	half, err := os.ReadFile(res.packPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "obj_1.tar.zst"+partialSuffix), half[:len(half)/2], 0o644); err != nil {
		t.Fatal(err)
	}
	var ranges []string
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ranges = append(ranges, r.URL.Path+" "+r.Header.Get("Range"))
		(&PackServer{Store: fake, NodeID: "node", Executors: []*Local{source}, Logger: source.Logger}).ServeHTTP(w, r)
	})
	order.Source.Token = "kairo_pack_secret"
	fake.copies = []store.CopyOrder{order}
	e.storeWork().copyDue(context.Background())
	if len(fake.copied) != 1 || fake.copied[0].SHA256 != res.packSHA256 || fake.copied[0].Bytes != res.packBytes {
		t.Fatalf("not copied: %+v\n%s", fake.copied, logs.String())
	}
	if strings.Join(ranges, ";") != "/packs/obj_1.tar.zst.files.tsv ;/packs/obj_1.tar.zst bytes="+strconv.Itoa(len(half)/2)+"-" {
		t.Fatalf("requests %q", ranges)
	}

	for _, p := range []string{"/packs/obj_1.tar.zst/../x", "/packs/..%2Fobj_1.tar.zst", "/packs/obj_1", "/outputs/exe_1"} {
		req, _ := http.NewRequest(http.MethodGet, server.URL+p, nil)
		req.Header.Set("Authorization", "Bearer kairo_pack_secret")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s: %s", p, resp.Status)
		}
	}
}

func TestHashUncachedReadsWhatWasWritten(t *testing.T) {
	dir := t.TempDir()
	body := bytes.Repeat([]byte("kairo"), 300001)
	if err := os.WriteFile(filepath.Join(dir, "f"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	sum, n, err := hashUncached(r, "f", filepath.Join(dir, "f"))
	if err != nil || n != int64(len(body)) || sum != sha256Hex(string(body)) {
		t.Fatalf("hash %s %d %v", sum, n, err)
	}
	if err := os.Mkdir(filepath.Join(dir, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := hashUncached(r, "d", filepath.Join(dir, "d")); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a directory hashed: %v", err)
	}
}

func TestASnapshotListIsCoveredByItsOutputs(t *testing.T) {
	header := manifestHeader + "\n"
	output := header + "ckpt/step_10.pt\t100\taaaa\t1\nlog.txt\t5\tbbbb\t2\n"
	if !listCovers(output, header+"ckpt/step_10.pt\t100\taaaa\t9\n", nil) {
		t.Fatal("a file in the output, touched since, not covered")
	}
	if listCovers(output, header+"ckpt/step_10.pt\t100\tcccc\t1\n", nil) {
		t.Fatal("a file overwritten since covered")
	}
	if listCovers(output, header+"ckpt/step_5.pt\t100\taaaa\t1\n", nil) {
		t.Fatal("a file removed since covered")
	}
	if !listCovers(output, header+"ckpt/step_5.pt/model.bin\t100\taaaa\t1\nlog.txt\t5\tbbbb\t2\n", []string{"ckpt/step_5.pt"}) {
		t.Fatal("a file of a checkpoint dropped from the run not covered")
	}
	if listCovers(output, header+"ckpt/step_5.ptx\t100\taaaa\t1\n", []string{"ckpt/step_5.pt"}) {
		t.Fatal("a file beside a dropped checkpoint covered")
	}
	if !listCovers(output, header, nil) || !listCovers(output, manifestHeader, nil) {
		t.Fatal("a list of no file not covered")
	}
	if listCovers(output, "", nil) || listCovers(output, "ckpt/step_10.pt\t100\taaaa\t9\n", nil) {
		t.Fatal("a list with no header covered")
	}
	if listSHA("x") != "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881" {
		t.Fatal("list sha256")
	}
}

func TestASnapshotIsSupersededByLaterOnesAndDroppedCheckpoints(t *testing.T) {
	header := manifestHeader + "\n"
	snapshot := header + "ckpt/step_10/model.bin\t100\taaaa\t1\nlog.txt\t5\tbbbb\t2\n"
	later := []string{header + "ckpt/step_20/model.bin\t100\tcccc\t3\nlog.txt\t9\tdddd\t4\n"}
	if !listSuperseded(snapshot, later, []string{"ckpt/step_10"}) {
		t.Fatal("a snapshot whose log is newer later and whose checkpoint is dropped not superseded")
	}
	if listSuperseded(snapshot, later, nil) {
		t.Fatal("a snapshot holding a checkpoint still kept superseded")
	}
	if listSuperseded(header+"config.json\t5\teeee\t1\nckpt/step_10/model.bin\t100\taaaa\t1\n", later, []string{"ckpt/step_10"}) {
		t.Fatal("a snapshot holding a file no later snapshot holds superseded")
	}
	if listSuperseded(header+"log.txt\t5\tbbbb\t2\n", nil, nil) {
		t.Fatal("a snapshot superseded with nothing later and nothing dropped")
	}
	if !listSuperseded(header+"a\\tb\t5\tbbbb\t2\n", []string{header + "a\\tb\t6\tffff\t3\n"}, nil) {
		t.Fatal("an escaped name not matched")
	}
}
