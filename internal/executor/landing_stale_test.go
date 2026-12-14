package executor

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func landingSetup(t *testing.T) (string, string, store.FetchOrder, *fakeFetches, *storeWorker, *bytes.Buffer) {
	t.Helper()
	ctx := context.Background()
	base := t.TempDir()
	from, to := filepath.Join(base, "from"), filepath.Join(base, "to")
	for _, d := range []string{from, to} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	outputTree(t, from, "exe_run")
	res, err := (localStoreFS{}).Pack(ctx, from, kindOutput, "exe_run", "obj_new")
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeFetches{}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "from", Class: machine.StoreVolatile, Root: from}, fs: localStoreFS{}, usable: true},
		{decl: machine.Store{ID: "to", Class: machine.StoreVolatile, Root: to}, fs: localStoreFS{}, usable: true},
	}
	order := store.FetchOrder{ObjectID: "obj_new", StoreID: "to", Root: to, PackBytes: res.packBytes, ContentBytes: res.contentBytes,
		PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash, Source: store.CopySource{Local: true, StoreID: "from", Root: from}, RunID: "exe_run"}
	fake.orders = []store.FetchOrder{order}
	return from, to, order, fake, e.storeWork(), &logs
}

func TestAnOutputDirectoryNotLandedFromTheOrdersObjectIsLandedAgain(t *testing.T) {
	_, to, _, fake, w, logs := landingSetup(t)
	stale := outputTree(t, to, "exe_run")
	if err := os.WriteFile(filepath.Join(stale, "ckpt", "step-50.pt"), []byte("older"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(stale, "ckpt", "step-100.pt")); err != nil {
		t.Fatal(err)
	}
	w.fetchDue(context.Background())
	landed := filepath.Join(to, outputDirName, "exe_run")
	if len(fake.made) != 1 || fake.made[0].Path != landed {
		t.Fatalf("made %+v\n%s", fake.made, logs.String())
	}
	if _, err := os.Stat(filepath.Join(landed, "ckpt", "step-50.pt")); !os.IsNotExist(err) {
		t.Fatalf("a directory left by an earlier landing was taken as this one: %v\n%s", err, logs.String())
	}
	if body, err := os.ReadFile(filepath.Join(landed, "ckpt", "step-100.pt")); err != nil || len(body) != 4096 {
		t.Fatalf("checkpoint %d bytes, %v", len(body), err)
	}
	r, err := os.OpenRoot(landed)
	if err != nil {
		t.Fatal(err)
	}
	from, err := readMarkerOf(r, landedMarker)
	r.Close()
	if err != nil || from != "obj_new" {
		t.Fatalf("landed from %q %v", from, err)
	}
	fake.made = nil
	w.fetchDue(context.Background())
	if len(fake.made) != 1 || fake.made[0].Path != landed {
		t.Fatalf("landed from this object, taken again: %+v\n%s", fake.made, logs.String())
	}
}

func TestWhatIsBroughtWithNoRecordToTakeItIsRemovedIfJustMade(t *testing.T) {
	_, to, _, fake, w, logs := landingSetup(t)
	fake.gone = true
	w.fetchDue(context.Background())
	landed := filepath.Join(to, outputDirName, "exe_run")
	if len(fake.made) != 1 {
		t.Fatalf("made %+v\n%s", fake.made, logs.String())
	}
	if _, err := os.Stat(landed); !os.IsNotExist(err) {
		t.Fatalf("a landing whose record was gone left %s: %v\n%s", landed, err, logs.String())
	}
	fake.gone = false
	w.retryWithin(&w.fetches, "obj_new@exe_run", 0)
	w.fetchDue(context.Background())
	if _, err := os.Stat(landed); err != nil {
		t.Fatalf("landed again: %v\n%s", err, logs.String())
	}
	fake.gone = true
	w.retryWithin(&w.fetches, "obj_new@exe_run", 0)
	w.fetchDue(context.Background())
	if _, err := os.Stat(landed); err != nil {
		t.Fatalf("a directory there before the record was refused was removed: %v\n%s", err, logs.String())
	}
}

func TestAnOutputDirectoryInUseHereIsNotLandedOver(t *testing.T) {
	_, to, _, fake, w, logs := landingSetup(t)
	stale := outputTree(t, to, "exe_run")
	w.mu.Lock()
	w.outputRuns = map[string]string{"att_running": "exe_run"}
	w.mu.Unlock()
	w.fetchDue(context.Background())
	if len(fake.made) != 0 {
		t.Fatalf("landed over a run's directory in use here: %+v\n%s", fake.made, logs.String())
	}
	if body, err := os.ReadFile(filepath.Join(stale, "ckpt", "step-100.pt")); err != nil || len(body) != 4096 {
		t.Fatalf("the directory in use: %d bytes, %v", len(body), err)
	}
}
