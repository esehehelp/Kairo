package executor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestACopyLeftBetweenItsRenamesIsFoundMadeWhenItsSourceIsGone(t *testing.T) {
	ctx := context.Background()
	durable := t.TempDir()
	res := packed(t, filepath.Join(t.TempDir(), "volatile"))
	fake := &fakeAbandons{fakeRetire: &fakeRetire{fakeCopies: newFakeCopies()}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "e-durable", Class: machine.StoreDurable, Root: durable}, fs: localStoreFS{}, usable: true}}
	dir := filepath.Join(durable, objectsDirName, "202612")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	copyTestFile(t, res.manifestPath, filepath.Join(dir, "obj_between"+packSuffix+manifestSuffix))
	copyTestFile(t, res.packPath, filepath.Join(dir, "obj_between"+packSuffix+partialSuffix))
	copyTestFile(t, res.manifestPath, filepath.Join(dir, "obj_fetched"+packSuffix+manifestSuffix+partialSuffix))
	copyTestFile(t, res.packPath, filepath.Join(dir, "obj_fetched"+packSuffix+partialSuffix))
	for _, name := range []string{packSuffix + partialSuffix, packSuffix + descriptionSuffix + partialSuffix, packSuffix + manifestSuffix + partialSuffix} {
		if err := os.WriteFile(filepath.Join(dir, "obj_left"+name), []byte("left"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	order := func(id string) store.CopyOrder {
		return store.CopyOrder{ObjectID: id, StoreID: "e-durable", Root: durable, Month: "202612", PackBytes: res.packBytes, PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash, Abandon: true, Reserved: "r-" + id}
	}
	fake.copies = []store.CopyOrder{order("obj_between"), order("obj_fetched"), order("obj_left")}
	e.storeWork().copyDue(ctx)
	if len(fake.abandoned) != 1 || fake.abandoned[0] != "obj_left@r-obj_left" {
		t.Fatalf("abandoned %v\n%s", fake.abandoned, logs.String())
	}
	if len(fake.copied) != 2 || fake.copied[0].ObjectID != "obj_between" || fake.copied[1].ObjectID != "obj_fetched" {
		t.Fatalf("copies found made, recorded: %+v\n%s", fake.copied, logs.String())
	}
	for _, id := range []string{"obj_between", "obj_fetched"} {
		if !exists(filepath.Join(dir, id+packSuffix)) || !exists(filepath.Join(dir, id+packSuffix+manifestSuffix)) || exists(filepath.Join(dir, id+packSuffix+partialSuffix)) {
			t.Fatalf("%s not put in place", id)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "obj_left") {
			t.Fatalf("%s left by an abandoned copy", entry.Name())
		}
	}
}

func TestAShedCopyTakesItsPartialFilesToo(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "objects", "202612")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	pack := "obj_1" + packSuffix
	for _, name := range []string{pack, pack + manifestSuffix, pack + descriptionSuffix, pack + partialSuffix, pack + manifestSuffix + partialSuffix, pack + descriptionSuffix + partialSuffix} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := removeObjectCopy(root, "202612", "obj_1"); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("left: %v %v", entries, err)
	}
}

func TestAPackEndingShortKeepsWhatCameForTheNextTry(t *testing.T) {
	r, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	open := func(string, int64) (io.ReadCloser, int64, error) {
		return io.NopCloser(strings.NewReader("half")), 0, nil
	}
	err = writeFrom(context.Background(), r, "p.partial", open, "p", true, 8)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("a pack ending at 4 of its 8 bytes: %v", err)
	}
	if fi, err := r.Stat("p.partial"); err != nil || fi.Size() != 4 {
		t.Fatalf("what came: %v %v", fi, err)
	}
}

func TestARangeRefusedFromTheStartIsAnError(t *testing.T) {
	var asked atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
	}))
	defer server.Close()
	var logs bytes.Buffer
	e := storesExecutor(t, newFakeCopies(), &logs)
	e.PackClient = server.Client()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	o := store.CopyOrder{Source: store.CopySource{Addr: strings.TrimPrefix(server.URL, "https://"), Token: "t"}}
	if _, _, err := e.storeWork().fetchRemote(ctx, o, "obj_1"+packSuffix, 100); err == nil || ctx.Err() != nil || asked.Load() != 2 {
		t.Fatalf("416 from an offset and again from the start: %v after %d asks", err, asked.Load())
	}
}
