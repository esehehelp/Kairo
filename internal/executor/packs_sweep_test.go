package executor

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestPacksAreListedAndOnlyThoseNamedAreRemoved(t *testing.T) {
	root := t.TempDir()
	packs := filepath.Join(root, packsDirName)
	if err := os.MkdirAll(filepath.Join(packs, "obj_dir"+packSuffix), 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"obj_done" + packSuffix:                                  "12345",
		"obj_done" + packSuffix + manifestSuffix:                 "ab",
		"obj_done" + packSuffix + partialSuffix:                  "c",
		"obj_kept" + packSuffix:                                  "1234567",
		"obj_kept" + packSuffix + manifestSuffix + partialSuffix: "x",
		"notes.txt":                         "not a pack",
		"obj_done" + packSuffix + ".backup": "an operator's copy",
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(packs, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s := servedStore{decl: machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}
	var obs store.StoreObservation
	scanPacks(s, &obs)
	if !obs.PacksScanned || len(obs.Packs) != 2 || obs.Packs["obj_done"] != 8 || obs.Packs["obj_kept"] != 8 {
		t.Fatalf("packs %+v scanned %v", obs.Packs, obs.PacksScanned)
	}
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeStores{}, &logs)
	e.storeWork().removeLeftoverPacks(s, []string{"obj_done"})
	for name := range files {
		gone := !exists(filepath.Join(packs, name))
		id, ok := packFileID(name)
		if want := ok && id == "obj_done"; gone != want {
			t.Fatalf("%s removed %v, want %v\n%s", name, gone, want, logs.String())
		}
	}
	linked := t.TempDir()
	if err := os.Symlink(packs, filepath.Join(linked, packsDirName)); err == nil {
		var through store.StoreObservation
		scanPacks(servedStore{decl: machine.Store{ID: "linked", Root: linked}, fs: localStoreFS{}, usable: true}, &through)
		if through.PacksScanned || len(through.Packs) != 0 {
			t.Fatalf("a packs directory that is a link counted as the store's: %+v", through)
		}
	}
	var none store.StoreObservation
	scanPacks(servedStore{decl: machine.Store{ID: "empty", Root: t.TempDir()}, fs: localStoreFS{}, usable: true}, &none)
	if !none.PacksScanned || len(none.Packs) != 0 {
		t.Fatalf("a store with no packs directory: %+v", none)
	}
}
