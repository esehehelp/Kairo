package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

// A project's cache is reported with its bytes, and removed when ordered
// evicted, but not while an attempt of the project launched here uses it
// (issue #54 (c)).
func TestAProjectsCacheIsReportedAndEvictedWhenUnused(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "volatile")
	dir, err := (localStoreFS{}).CreateKind(ctx, root, kindCache, "scp_1")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "uv"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "uv", "torch.whl"), bytes.Repeat([]byte{1}, 5000), 0o644); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeEvictions{fakeCopies: newFakeCopies()}, &logs)
	s := servedStore{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}
	var obs store.StoreObservation
	e.storeWork().scanCaches(ctx, s, &obs)
	if !obs.CachesScanned || obs.Caches["scp_1"] < 5000 {
		t.Fatalf("caches reported %+v", obs)
	}
	order := store.EvictionOrder{ObjectID: "scp_1", Kind: store.EvictCache, StoreID: "c-scratch", Root: root}
	e.useCache("scp_1", "att_1")
	if err := e.storeWork().evictCache(ctx, s, order); !errors.Is(err, errEvictInUse) {
		t.Fatalf("a cache in use evicted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "uv", "torch.whl")); err != nil {
		t.Fatalf("a cache in use lost its files: %v", err)
	}
	e.mu.Lock()
	e.endCacheUseLocked("att_1")
	e.mu.Unlock()
	if err := e.storeWork().evictCache(ctx, s, order); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("the cache is still there: %v", err)
	}
}
