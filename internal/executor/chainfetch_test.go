package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestACheckpointsSnapshotsAreBroughtAsTheOutputWasThen(t *testing.T) {
	mtimeOnly(t)
	ctx := context.Background()
	base := t.TempDir()
	from, to := filepath.Join(base, "from"), filepath.Join(base, "to")
	if err := os.MkdirAll(to, 0o755); err != nil {
		t.Fatal(err)
	}
	fs := localStoreFS{}
	dir, err := fs.CreateKind(ctx, from, kindOutput, "exe_run")
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, body string, at time.Time) {
		t.Helper()
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, at, at); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-3 * time.Hour)
	write("a.txt", "gone by the checkpoint", old)
	write("b.txt", "first", old)
	write("d/keep.txt", "kept as it was", old)
	first, err := fs.PackSince(ctx, from, kindOutput, "exe_run", "obj_s1", time.Time{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "a.txt")); err != nil {
		t.Fatal(err)
	}
	write("b.txt", "second", time.Now())
	write("c.txt", "new", time.Now())
	if err := os.MkdirAll(filepath.Join(dir, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	second, err := fs.PackSince(ctx, from, kindOutput, "exe_run", "obj_s2", time.Now().Add(-time.Hour), first.present)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeFetches{}, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "from", Class: machine.StoreDurable, Root: from}, fs: fs, usable: true},
		{decl: machine.Store{ID: "to", Class: machine.StoreVolatile, Root: to}, fs: fs, usable: true},
	}
	served := map[string]servedStore{"from": e.storeWork().stores[0]}
	src := store.CopySource{Local: true, StoreID: "from", Root: from}
	head := store.FetchOrder{ObjectID: "obj_s2", StoreID: "to", Root: to, PackBytes: second.packBytes, ContentBytes: second.contentBytes,
		PackSHA256: second.packSHA256, ManifestSHA256: second.manifestHash, Source: src, PresentListed: true}
	alone := head
	if _, err := e.storeWork().fetchOne(ctx, e.storeWork().stores[1], alone, served); !errors.Is(err, errChainIncomplete) {
		t.Fatalf("the last snapshot alone, missing what the first holds: %v", err)
	}
	if exists(filepath.Join(to, inputsDirName, "obj_s2")) || exists(filepath.Join(to, inputsDirName, "obj_s2"+partialSuffix)) {
		t.Fatal("a chain that does not make up the output left a directory")
	}
	head.Chain = []store.FetchPart{{ObjectID: "obj_s1", PackBytes: first.packBytes, ContentBytes: first.contentBytes, PackSHA256: first.packSHA256, ManifestSHA256: first.manifestHash, Source: src}}
	made, err := e.storeWork().fetchOne(ctx, e.storeWork().stores[1], head, served)
	if err != nil {
		t.Fatal(err)
	}
	got := filepath.Join(to, inputsDirName, "obj_s2")
	for name, want := range map[string]string{"b.txt": "second", "c.txt": "new", "d/keep.txt": "kept as it was"} {
		if body, err := os.ReadFile(filepath.Join(got, filepath.FromSlash(name))); err != nil || string(body) != want {
			t.Fatalf("%s: %q %v", name, body, err)
		}
	}
	for _, name := range []string{"a.txt", presentListName, outputMarkerName} {
		if exists(filepath.Join(got, name)) {
			t.Fatalf("%s brought", name)
		}
	}
	if !exists(filepath.Join(got, "empty")) || made.Path != got || made.Bytes != int64(len("second")+len("new")+len("kept as it was")) {
		t.Fatalf("made %+v, empty directory there %v", made, exists(filepath.Join(got, "empty")))
	}
	if entries, _ := os.ReadDir(filepath.Join(to, inputsDirName)); len(entries) != 1 {
		t.Fatalf("left in inputs: %v", entries)
	}
}
