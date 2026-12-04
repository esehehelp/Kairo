package executor

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"kairo/internal/loader"
	"kairo/internal/machine"
)

func TestTheRawCacheCutsACompressedFileIntoUnitsOnce(t *testing.T) {
	var plain bytes.Buffer
	for i := 0; i < 5000; i++ {
		fmt.Fprintf(&plain, "record %d\n", i)
	}
	var packed bytes.Buffer
	gz := gzip.NewWriter(&packed)
	gz.Write(plain.Bytes())
	gz.Close()
	content := packed.Bytes()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "raw.txt.gz", time.Time{}, bytes.NewReader(content))
	}))
	defer srv.Close()
	root, err := os.MkdirTemp("", "ku")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	fake := &fakeRaws{identities: map[string]loader.File{}, counts: map[string]int64{}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	served := servedStore{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}
	e.storeWork().stores = []servedStore{served}
	cache, err := e.storeWork().rawCacheFor(served)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.close()
	cache.floor = func() int64 { return 0 }
	ctx := context.Background()
	file := loader.File{Name: "raw.txt.gz", URL: srv.URL + "/raw.txt.gz"}
	const a1 = "att_00000000000000000000000000000011"
	view, _, err := cache.attach(rawLaunch(a1, file), false)
	if err != nil {
		t.Fatal(err)
	}
	agent := loader.NewAgent(view, loader.HTTPOrigin{})
	got, path, records, err := agent.Units(ctx, file, "text", "")
	if err != nil {
		t.Fatal(err)
	}
	name, _ := loader.UnitsFileName(got.SHA256, "text", "", file.Name)
	if records != 5000 || path != filepath.Join(view, name) || !got.Identified() {
		t.Fatalf("units %s of %d records for %+v", path, records, got)
	}
	if n, err := loader.UnitsRecords(filepath.Join(cache.dir, name)); err != nil || n != 5000 {
		t.Fatalf("kept units of %d records: %v", n, err)
	}
	if _, again, n, err := agent.Units(ctx, file, "text", ""); err != nil || again != path || n != 5000 {
		t.Fatalf("asked again: %s %d %v", again, n, err)
	}
	if _, _, _, err := agent.Units(ctx, file, "jsonl", "text"); !errors.Is(err, loader.ErrRefused) {
		t.Fatalf("a reading the attempt does not have: %v", err)
	}
	if runtime.GOOS == "linux" {
		if err := removeRaw(root, got.SHA256); !errors.Is(err, errEvictInUse) {
			t.Fatalf("evicted while an attempt holds it: %v", err)
		}
		os.Remove(filepath.Join(view, got.SHA256))
		if err := removeRaw(root, got.SHA256); !errors.Is(err, errEvictInUse) {
			t.Fatalf("evicted while an attempt holds its units: %v", err)
		}
		os.Remove(path)
	}
	if err := removeRaw(root, got.SHA256); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cache.dir, name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("units left after their raw file: %v", err)
	}
}
