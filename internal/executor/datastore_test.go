package executor

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"kairo/internal/config"
	"kairo/internal/machine"
	"kairo/internal/store"
)

func testFilesystem(dir string) string {
	if runtime.GOOS == "windows" {
		return filepath.VolumeName(dir)
	}
	if m := mountOf(dir); m != "" {
		return m
	}
	return dir
}

func otherFilesystem() string {
	if runtime.GOOS == "windows" {
		return "Q:"
	}
	return "/proc"
}

type fakeStores struct {
	Coordinator
	mu          sync.Mutex
	stores      []machine.Store
	err         error
	observed    []store.StoreObservation
	removePacks []string
}

func (f *fakeStores) NodeStores(context.Context, string) ([]machine.Store, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]machine.Store(nil), f.stores...), f.err
}

func (f *fakeStores) ObserveStore(_ context.Context, obs store.StoreObservation) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.observed = append(f.observed, obs)
	return f.removePacks, nil
}

func storesExecutor(t *testing.T, st Coordinator, logs *bytes.Buffer) *Local {
	t.Helper()
	e := NewLocal("exec", st, t.TempDir(), slog.New(slog.NewTextHandler(logs, nil)))
	e.NodeID = "node"
	return e
}

func TestStoresUnavailableAreWarnedOnce(t *testing.T) {
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeStores{err: errors.New("agent API 404: 404 page not found")}, &logs)
	for i := 0; i < 3; i++ {
		e.storeWork().storesAt = e.storeWork().storesAt.AddDate(-1, 0, 0)
		e.storeWork().refreshStores(context.Background())
	}
	if n := strings.Count(logs.String(), "cannot read this node's stores"); n != 1 {
		t.Fatalf("warned %d times:\n%s", n, logs.String())
	}
	if len(e.storeWork().servedStores()) != 0 {
		t.Fatalf("stores without a daemon that has them: %+v", e.storeWork().servedStores())
	}
}

func TestStoresServedMadeAndChecked(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "wrong-root"), 0o755); err != nil {
		t.Fatal(err)
	}
	fake := &fakeStores{stores: []machine.Store{
		{ID: "local", Class: machine.StoreVolatile, Node: "node", Root: filepath.Join(dir, "local-root"), Filesystem: testFilesystem(dir)},
		{ID: "missing", Class: machine.StoreDurable, Node: "node", Root: filepath.Join(dir, "durable-root"), Filesystem: testFilesystem(dir)},
		{ID: "wrong", Class: machine.StoreDurable, Node: "node", Root: filepath.Join(dir, "wrong-root"), Filesystem: otherFilesystem()},
		{ID: "other-only", Class: machine.StoreVolatile, Node: "node", Executor: "other-executor", Root: "/var/tmp/kairo", Filesystem: "D:"},
	}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().refreshStores(context.Background())
	served := e.storeWork().servedStores()
	if len(served) != 3 || served[0].decl.ID != "local" || !served[0].usable ||
		served[1].decl.ID != "missing" || served[1].usable || !strings.Contains(served[1].problem, "is not there") ||
		served[2].decl.ID != "wrong" || served[2].usable || !strings.Contains(served[2].problem, "is not on filesystem") {
		t.Fatalf("served: %+v", served)
	}
	if _, err := os.Stat(filepath.Join(dir, "durable-root")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a durable root was made: %v", err)
	}
	if fi, err := os.Stat(filepath.Join(dir, "local-root")); err != nil || !fi.IsDir() {
		t.Fatalf("root not made: %v", err)
	}
	obs := e.storeWork().observeStore(context.Background(), served[0])
	if !obs.Usable || obs.TotalBytes == nil || obs.FreeBytes == nil || *obs.TotalBytes <= 0 || obs.Problem != "" || len(obs.Scratch) != 0 {
		t.Fatalf("observation: %+v", obs)
	}
	if obs = e.storeWork().observeStore(context.Background(), served[1]); obs.Usable || obs.TotalBytes != nil || obs.Problem == "" {
		t.Fatalf("unusable observation: %+v", obs)
	}
}

type observedStoreFS struct {
	localStoreFS
	sized    int64
	listErr  error
	usageErr error
}

func (f *observedStoreFS) List(context.Context, string) ([]string, []string, error) {
	return []string{"att_1"}, nil, f.listErr
}

func (f *observedStoreFS) ListKind(_ context.Context, _ string, kind dirKind) ([]string, []string, error) {
	if kind != kindOutput {
		return nil, nil, nil
	}
	return []string{"run_1"}, nil, nil
}

func (f *observedStoreFS) Size(context.Context, string) (int64, error) {
	f.sized++
	return 10, nil
}

func (f *observedStoreFS) Usage(context.Context, string) (int64, int64, error) {
	return 100, 100 - 10*f.sized, f.usageErr
}

func TestStoreUsageIsSampledAfterScanningScratchAndOutputs(t *testing.T) {
	e := &Local{ID: "exec"}
	fs := &observedStoreFS{}
	s := servedStore{decl: machine.Store{ID: "data"}, fs: fs, usable: true}
	obs := e.storeWork().observeStore(context.Background(), s)
	if obs.FreeBytes == nil || *obs.FreeBytes != 80 || !obs.ScratchScanned || !obs.OutputsScanned || obs.Problem != "" {
		t.Fatalf("observation: %+v, sized %d", obs, fs.sized)
	}

	fs.listErr = errors.New("cannot list")
	obs = e.storeWork().observeStore(context.Background(), s)
	if obs.FreeBytes == nil || obs.ScratchScanned || obs.Problem != "scratch: cannot list" {
		t.Fatalf("observation with scratch error: %+v", obs)
	}
	fs.usageErr = errors.New("cannot stat")
	obs = e.storeWork().observeStore(context.Background(), s)
	if obs.FreeBytes != nil || obs.Problem != "usage: cannot stat" {
		t.Fatalf("observation with usage error: %+v", obs)
	}
}

type placedFS struct {
	storeFS
	places map[string]string
}

func (p placedFS) Place(_ context.Context, root string) (string, error) { return p.places[root], nil }

func TestVolatileStoreSharingAPlaceIsRefused(t *testing.T) {
	fs := placedFS{places: map[string]string{"/data/d": "8:2:/d", "/data/v": "8:2:/d", "/data/w": "8:2:/d/sub", "/srv/k": "8:1:/srv/k", "/elsewhere": ""}}
	served := []servedStore{
		{decl: machine.Store{ID: "durable", Class: machine.StoreDurable, Root: "/data/d"}, fs: fs, usable: true},
		{decl: machine.Store{ID: "bound", Class: machine.StoreVolatile, Root: "/data/v"}, fs: fs, usable: true},
		{decl: machine.Store{ID: "inside", Class: machine.StoreVolatile, Root: "/data/w"}, fs: fs, usable: true},
		{decl: machine.Store{ID: "own", Class: machine.StoreVolatile, Root: "/srv/k"}, fs: fs, usable: true},
		{decl: machine.Store{ID: "unknown", Class: machine.StoreVolatile, Root: "/elsewhere"}, fs: fs, usable: true},
	}
	refuseSharedPlaces(context.Background(), served)
	for i, want := range []bool{true, false, false, true, true} {
		if served[i].usable != want {
			t.Fatalf("%s usable %v (%s)", served[i].decl.ID, served[i].usable, served[i].problem)
		}
	}
	if !strings.Contains(served[1].problem, "where store durable's root /data/d is") {
		t.Fatalf("problem: %s", served[1].problem)
	}
}

func TestScanCountsOnlyKairosScratch(t *testing.T) {
	root := t.TempDir()
	mk := func(name, marker string, size int) string {
		d := filepath.Join(root, scratchDirName, name)
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		if marker != "" {
			if err := os.WriteFile(filepath.Join(d, scratchMarkerName), []byte(marker+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(d, "data"), make([]byte, size), 0o644); err != nil {
			t.Fatal(err)
		}
		return d
	}
	mk("att_1", "att_1", 10)
	mk("att_2", "another", 20)
	mk("att_3", "", 30)
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, scratchMarkerName), []byte("att_4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "big"), make([]byte, 1000), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Symlink(outside, filepath.Join(root, scratchDirName, "att_4"))
	sizes, err := localStoreFS{}.Scan(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	if len(sizes) != 1 || sizes["att_1"] != 10+int64(len("att_1\n")) {
		t.Fatalf("sizes: %v", sizes)
	}
	if empty, err := (localStoreFS{}).Scan(context.Background(), t.TempDir()); err != nil || len(empty) != 0 {
		t.Fatalf("a root without scratch: %v %v", empty, err)
	}
}

func TestAContainersStoresEngineIsMeasuredForIncusAndWslcOnly(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(engineBase(root), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(engineBase(root), incusImageName), make([]byte, 64<<10), 0o644); err != nil {
		t.Fatal(err)
	}
	s := servedStore{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root, Containers: true}, fs: localStoreFS{}, usable: true}
	for kind, measured := range map[string]bool{config.KindIncus: true, config.KindWSLC: true, "process": false} {
		var logs bytes.Buffer
		e := storesExecutor(t, &fakeHealth{}, &logs)
		e.Kind = kind
		obs := e.storeWork().observeStore(context.Background(), s)
		if (obs.EngineBytes > 0) != measured {
			t.Fatalf("%s: engine bytes %d", kind, obs.EngineBytes)
		}
	}
}
