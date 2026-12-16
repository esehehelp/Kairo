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

func TestACheckpointsSnapshotsLandAsTheRunsOutputWasThen(t *testing.T) {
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
	write("ckpt/step-5.pt", "gone by the checkpoint", old)
	write("train.log", "step 5", old)
	write("ckpt/config.json", "kept as it was", old)
	first, err := fs.PackSince(ctx, from, kindOutput, "exe_run", "obj_s1", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "ckpt", "step-5.pt")); err != nil {
		t.Fatal(err)
	}
	write("train.log", "step 7", time.Now())
	write("ckpt/step-7.pt", "the checkpoint", time.Now())
	if err := os.MkdirAll(filepath.Join(dir, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	second, err := fs.PackSince(ctx, from, kindOutput, "exe_run", "obj_s2", time.Now().Add(-time.Hour))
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
		PackSHA256: second.packSHA256, ManifestSHA256: second.manifestHash, Source: src, PresentListed: true, RunID: "exe_rerun"}
	landed := filepath.Join(to, outputDirName, "exe_rerun")
	if _, err := e.storeWork().landOne(ctx, e.storeWork().stores[1], head, served); !errors.Is(err, errChainIncomplete) {
		t.Fatalf("the last snapshot alone, missing what the first holds: %v", err)
	}
	if exists(landed) {
		t.Fatal("a chain that does not make up the output landed")
	}
	head.Chain = []store.FetchPart{{ObjectID: "obj_s1", PackBytes: first.packBytes, ContentBytes: first.contentBytes, PackSHA256: first.packSHA256, ManifestSHA256: first.manifestHash, Source: src}}
	made, err := e.storeWork().landOne(ctx, e.storeWork().stores[1], head, served)
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"train.log": "step 7", "ckpt/step-7.pt": "the checkpoint", "ckpt/config.json": "kept as it was"} {
		if body, err := os.ReadFile(filepath.Join(landed, filepath.FromSlash(name))); err != nil || string(body) != want {
			t.Fatalf("%s: %q %v", name, body, err)
		}
	}
	for _, name := range []string{"ckpt/step-5.pt", presentListName} {
		if exists(filepath.Join(landed, filepath.FromSlash(name))) {
			t.Fatalf("%s landed", name)
		}
	}
	r, err := os.OpenRoot(landed)
	if err != nil {
		t.Fatal(err)
	}
	named, err := readMarkerOf(r, kindOutput.marker)
	from2, err2 := readMarkerOf(r, landedMarker)
	r.Close()
	if err != nil || named != "exe_rerun" || err2 != nil || from2 != "obj_s2" {
		t.Fatalf("markers %q %v, %q %v", named, err, from2, err2)
	}
	if !exists(filepath.Join(landed, "empty")) || made.Path != landed || made.RunID != "exe_rerun" || made.Bytes <= 0 {
		t.Fatalf("made %+v, empty directory there %v", made, exists(filepath.Join(landed, "empty")))
	}
	if entries, _ := os.ReadDir(filepath.Join(to, inputsDirName)); len(entries) != 0 {
		t.Fatalf("left in inputs: %v", entries)
	}
	again, err := e.storeWork().landOne(ctx, e.storeWork().stores[1], head, served)
	if err != nil || again.Path != landed {
		t.Fatalf("landed again: %+v %v", again, err)
	}
}
