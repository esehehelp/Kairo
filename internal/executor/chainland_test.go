package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestACheckpointsSnapshotsLandAsTheRunsOutputWasThen(t *testing.T) {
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
	literal := dir
	if runtime.GOOS == "windows" {
		literal = `\\?\` + dir
	}
	write := func(name, body string, at time.Time) {
		t.Helper()
		p := filepath.Join(literal, filepath.FromSlash(name))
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
	start := time.Now().Add(-4 * time.Hour)
	at := func(minutes int) time.Time { return start.Add(time.Duration(minutes) * time.Minute) }
	var last []string
	pack := func(id string, since time.Time) packResult {
		t.Helper()
		res, err := fs.PackSince(ctx, from, kindOutput, "exe_run", id, since, last)
		if err != nil {
			t.Fatal(err)
		}
		last = res.present
		return res
	}
	write("ckpt/step-5.pt", "gone by the checkpoint", at(0))
	write("train.log", "step 5", at(0))
	write("ckpt/config.json", "version one", at(0))
	write("ckpt/LPT9", "a name Windows keeps", at(0))
	first := pack("obj_s1", time.Time{})
	write("ckpt/config.json", "version two", at(60))
	second := pack("obj_s2", at(30))
	for _, name := range []string{"ckpt/step-5.pt", "ckpt/LPT9"} {
		if err := os.Remove(filepath.Join(literal, filepath.FromSlash(name))); err != nil {
			t.Fatal(err)
		}
	}
	write("train.log", "step 7", at(120))
	write("ckpt/step-7.pt", "the checkpoint", at(120))
	if err := os.MkdirAll(filepath.Join(dir, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	third := pack("obj_s3", at(90))
	write("train.log", "step 9", at(180))
	write("ckpt/config.json", "version 333", at(180))
	pack("obj_s4", at(150))
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeFetches{}, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "from", Class: machine.StoreDurable, Root: from}, fs: fs, usable: true},
		{decl: machine.Store{ID: "to", Class: machine.StoreVolatile, Root: to}, fs: fs, usable: true},
	}
	served := map[string]servedStore{"from": e.storeWork().stores[0]}
	src := store.CopySource{Local: true, StoreID: "from", Root: from}
	part := func(id string, res packResult) store.FetchPart {
		return store.FetchPart{ObjectID: id, PackBytes: res.packBytes, ContentBytes: res.contentBytes, PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash, Source: src}
	}
	head := store.FetchOrder{ObjectID: "obj_s3", StoreID: "to", Root: to, PackBytes: third.packBytes, ContentBytes: third.contentBytes,
		PackSHA256: third.packSHA256, ManifestSHA256: third.manifestHash, Source: src, PresentListed: true, RunID: "exe_rerun"}
	landed := filepath.Join(to, outputDirName, "exe_rerun")
	if _, err := e.storeWork().landOne(ctx, e.storeWork().stores[1], head, served); !errors.Is(err, errChainIncomplete) {
		t.Fatalf("the last snapshot alone, missing what the first holds: %v", err)
	}
	if exists(landed) {
		t.Fatal("a chain that does not make up the output landed")
	}
	head.Chain = []store.FetchPart{part("obj_s1", first), part("obj_s2", second)}
	made, err := e.storeWork().landOne(ctx, e.storeWork().stores[1], head, served)
	if err != nil {
		t.Fatalf("%v\n%s", err, logs.String())
	}
	for name, want := range map[string]string{"train.log": "step 7", "ckpt/step-7.pt": "the checkpoint", "ckpt/config.json": "version two"} {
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
	landedFrom, fromErr := readMarkerOf(r, landedMarker)
	r.Close()
	if err != nil || named != "exe_rerun" || fromErr != nil || landedFrom != "obj_s3" {
		t.Fatalf("markers %q %v, %q %v", named, err, landedFrom, fromErr)
	}
	if !exists(filepath.Join(to, outputDirName, outerMarkerName(kindOutput, "exe_rerun"))) {
		t.Fatal("no marker beside the landed directory")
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
	sizing := &unsizedFS{}
	flaky := servedStore{decl: e.storeWork().stores[1].decl, fs: sizing, usable: true}
	head.RunID = "exe_sized"
	if _, err := e.storeWork().landOne(ctx, flaky, head, served); !errors.Is(err, errUnsized) {
		t.Fatalf("a chain whose size is not had: %v", err)
	}
	sizing.sized = true
	if _, err := e.storeWork().landOne(ctx, flaky, head, served); err != nil {
		t.Fatal(err)
	}
	if entries, _ := os.ReadDir(filepath.Join(to, inputsDirName)); len(entries) != 0 || !exists(filepath.Join(to, outputDirName, outerMarkerName(kindOutput, "exe_sized"))) {
		t.Fatalf("landed once its size was had, leaving in inputs %v", entries)
	}
}

var errUnsized = errors.New("size not had")

type unsizedFS struct {
	localStoreFS
	sized bool
}

func (f *unsizedFS) Size(ctx context.Context, dir string) (int64, error) {
	if !f.sized {
		return 0, errUnsized
	}
	return f.localStoreFS.Size(ctx, dir)
}
