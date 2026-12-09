package executor

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"kairo/internal/loader"
	"kairo/internal/machine"
	"kairo/internal/orchestration"
	"kairo/internal/store"
)

type fakeObjects struct {
	*fakeRaws
	omu     sync.Mutex
	sources store.ObjectFileSources
	oreads  map[string]store.ObjectRead
	asked   int
}

func (f *fakeObjects) ObjectFileSources(_ context.Context, _, _ string) (store.ObjectFileSources, error) {
	f.omu.Lock()
	defer f.omu.Unlock()
	f.asked++
	return f.sources, nil
}

func (f *fakeObjects) AuthorizeObjectRead(_ context.Context, _, objectID, path, token string) (store.ObjectRead, error) {
	f.omu.Lock()
	defer f.omu.Unlock()
	read, ok := f.oreads[objectID+"/"+path+"/"+token]
	if !ok {
		return store.ObjectRead{}, store.ErrNotFound
	}
	return read, nil
}

func placeObject(t *testing.T, root, objectID, rel string, body []byte) {
	t.Helper()
	p := filepath.Join(root, "inputs", objectID, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, body, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestAnObjectsFileIsReadWhereTheObjectIsPlaced(t *testing.T) {
	const objectID = "obj_0123456789abcdef0123456789abcdef"
	const rel = "fineweb/part-00000.jsonl.zst"
	content := bytes.Repeat([]byte("{\"text\":\"a line of an object\"}\n"), 30000)
	identity, err := loader.Identify(bytes.NewReader(content), rel, loader.DefaultChunkBytes)
	if err != nil {
		t.Fatal(err)
	}
	fileURL := orchestration.ObjectFileURL(objectID, rel)
	size := identity.Size
	declared := loader.File{Name: rel, URL: fileURL, Size: identity.Size, SHA256: identity.SHA256, PublishedSHA256: identity.SHA256, PublishedSize: &size}

	far := t.TempDir()
	placeObject(t, far, objectID, rel, content)
	farFake := &fakeObjects{fakeRaws: &fakeRaws{identities: map[string]loader.File{}, counts: map[string]int64{}},
		oreads: map[string]store.ObjectRead{objectID + "/" + rel + "/good": {StoreID: "far-v", Root: far, Dir: filepath.Join(far, "inputs", objectID)}}}
	var farLogs bytes.Buffer
	farExec := storesExecutor(t, farFake, &farLogs)
	farExec.storeWork().stores = []servedStore{{decl: machine.Store{ID: "far-v", Class: machine.StoreVolatile, Root: far}, fs: localStoreFS{}, usable: true}}
	server := httptest.NewTLSServer(&PackServer{Store: farFake, NodeID: "far", Executors: []*Local{farExec}, Logger: slog.New(slog.NewTextHandler(&farLogs, nil))})
	defer server.Close()

	fake := &fakeObjects{fakeRaws: &fakeRaws{identities: map[string]loader.File{}, counts: map[string]int64{}}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.PackClient = server.Client()
	root := t.TempDir()
	served := servedStore{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}
	e.storeWork().stores = []servedStore{served}
	cache, err := e.storeWork().rawCacheFor(served)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.close()
	cache.floor = func() int64 { return 0 }
	ctx := context.Background()
	addr := strings.TrimPrefix(server.URL, "https://")

	fake.sources = store.ObjectFileSources{Peers: []store.ObjectFileSource{{NodeID: "refusing", Addr: addr, Token: "not-issued"}, {NodeID: "far", Addr: addr, Token: "good"}}}
	got, kept, path, err := cache.make(ctx, declared)
	if err != nil {
		t.Fatalf("%v\n%s\n%s", err, logs.String(), farLogs.String())
	}
	unpinRaw(path)
	body, readErr := os.ReadFile(path)
	if !kept || got.SHA256 != identity.SHA256 || readErr != nil || !bytes.Equal(body, content) || !strings.Contains(logs.String(), "node_id=far") {
		t.Fatalf("from another node: kept %v %+v %v\n%s", kept, got, readErr, logs.String())
	}
	if !strings.Contains(farLogs.String(), "object file read refused") {
		t.Fatalf("a token not issued was taken:\n%s", farLogs.String())
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	fake.fakeRaws.identities = map[string]loader.File{}
	placeObject(t, root, objectID, rel, content)
	fake.sources = store.ObjectFileSources{Local: &store.ObjectFilePlace{StoreID: "v", Root: root, Dir: filepath.Join(root, "inputs", objectID)}}
	got, kept, path, err = cache.make(ctx, declared)
	if err != nil {
		t.Fatal(err)
	}
	unpinRaw(path)
	if !kept || got.SHA256 != identity.SHA256 {
		t.Fatalf("from this node: kept %v %+v", kept, got)
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	fake.fakeRaws.identities = map[string]loader.File{}
	fake.sources = store.ObjectFileSources{Wait: "object " + objectID + " is being brought to a node to be read from"}
	cache.fetch.GiveUp = 1
	if _, _, _, err = cache.make(ctx, declared); err == nil || !strings.Contains(err.Error(), "being brought") {
		t.Fatalf("an object on no node: %v", err)
	}

	cache.floor = func() int64 { return 1 << 62 }
	fake.sources = store.ObjectFileSources{Local: &store.ObjectFilePlace{StoreID: "v", Root: root, Dir: filepath.Join(root, "inputs", objectID)}}
	if _, _, _, err = cache.make(ctx, declared); err == nil || !strings.Contains(err.Error(), "read from the raw cache only") {
		t.Fatalf("an object's file with no room for it: %v", err)
	}
	if wanted := e.storeWork().rawWanted(); len(wanted) != 1 || wanted["v"] != max(declared.Size, 1) {
		t.Fatalf("room wanted for the file not kept: %v", wanted)
	}
	cache.floor = func() int64 { return 0 }
	if _, kept, path, err = cache.make(ctx, declared); err != nil || !kept {
		t.Fatalf("with room again: kept %v: %v", kept, err)
	}
	unpinRaw(path)
	if wanted := e.storeWork().rawWanted(); len(wanted) != 0 {
		t.Fatalf("room still wanted for a file kept: %v", wanted)
	}

	if _, err := openPlacedFile(root, objectID, "../escape"); !errors.Is(err, errOutsideRoot) {
		t.Fatalf("a path out of the object: %v", err)
	}
}
