package executor

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

type fakeAbandons struct {
	*fakeRetire
	amu       sync.Mutex
	abandoned []string
}

func (f *fakeAbandons) AbandonCopy(_ context.Context, _, objectID, _, reserved string) error {
	f.amu.Lock()
	defer f.amu.Unlock()
	f.abandoned = append(f.abandoned, objectID+"@"+reserved)
	return nil
}

func copyTestFile(t *testing.T, from, to string) {
	t.Helper()
	body, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(to, body, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestACopyWhoseSourceIsGoneIsAbandonedUnlessItWasMade(t *testing.T) {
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
	if err := os.WriteFile(filepath.Join(dir, "obj_gone"+packSuffix+partialSuffix), []byte("half a pack"), 0o644); err != nil {
		t.Fatal(err)
	}
	copyTestFile(t, res.packPath, filepath.Join(dir, "obj_made"+packSuffix))
	copyTestFile(t, res.manifestPath, filepath.Join(dir, "obj_made"+packSuffix+manifestSuffix))
	copyTestFile(t, res.packPath, filepath.Join(dir, "obj_half"+packSuffix))
	for _, name := range []string{"obj_wrong" + packSuffix, "obj_wrong" + packSuffix + manifestSuffix} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("not the pack"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	order := func(id string) store.CopyOrder {
		return store.CopyOrder{ObjectID: id, StoreID: "e-durable", Root: durable, Month: "202612", PackBytes: res.packBytes, PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash, Abandon: true, Reserved: "r-" + id}
	}
	fake.copies = []store.CopyOrder{order("obj_gone"), order("obj_made"), order("obj_half"), order("obj_wrong")}
	e.storeWork().copyDue(ctx)
	sort.Strings(fake.abandoned)
	if len(fake.abandoned) != 2 || fake.abandoned[0] != "obj_gone@r-obj_gone" || fake.abandoned[1] != "obj_wrong@r-obj_wrong" {
		t.Fatalf("abandoned %v: only copies whose files are known gone\n%s", fake.abandoned, logs.String())
	}
	if !exists(filepath.Join(dir, "obj_half"+packSuffix)) || exists(filepath.Join(dir, "obj_wrong"+packSuffix)) {
		t.Fatal("a final pack with no list was removed, or a copy not matching its pack was left")
	}
	if exists(filepath.Join(dir, "obj_gone"+packSuffix+partialSuffix)) {
		t.Fatal("the abandoned copy's partial file left")
	}
	if len(fake.copied) != 1 || fake.copied[0].ObjectID != "obj_made" || fake.copied[0].SHA256 != res.packSHA256 {
		t.Fatalf("a copy made before its source went, not recorded: %+v", fake.copied)
	}
	if !exists(filepath.Join(dir, "obj_made"+packSuffix)) {
		t.Fatal("a copy made before its source went was removed")
	}
}

func TestThePackLeftOfAGoneImportGoesAndWhatIsAtItsPathNow(t *testing.T) {
	ctx := context.Background()
	volatile := filepath.Join(t.TempDir(), "volatile")
	packs := filepath.Join(volatile, "packs")
	if err := os.MkdirAll(packs, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"obj_gone" + packSuffix, "obj_gone" + packSuffix + manifestSuffix} {
		if err := os.WriteFile(filepath.Join(packs, name), []byte("pack"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	again := filepath.Join(t.TempDir(), "data", "set")
	if err := os.MkdirAll(again, 0o755); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(again, "made-since.txt")
	if err := os.WriteFile(sentinel, []byte("not Kairo's"), 0o644); err != nil {
		t.Fatal(err)
	}
	fake := &fakeRetire{fakeCopies: newFakeCopies()}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Root: volatile}, fs: localStoreFS{}, usable: true}}
	fake.deletions = []store.DeletionOrder{{ObjectID: "obj_gone", Kind: store.ObjectImport, SourceID: "obj_gone", StoreID: "d-scratch", Root: volatile, Path: again}}
	e.storeWork().deleteDue(ctx)
	if exists(filepath.Join(packs, "obj_gone"+packSuffix)) || exists(filepath.Join(packs, "obj_gone"+packSuffix+manifestSuffix)) {
		t.Fatalf("the pack left of a gone import stays\n%s", logs.String())
	}
	if body, err := os.ReadFile(sentinel); err != nil || string(body) != "not Kairo's" {
		t.Fatalf("what is at the gone import's path now was touched: %q %v", body, err)
	}
	if len(fake.settled) != 1 || fake.settled[0].State != store.SourceKept {
		t.Fatalf("settled %+v", fake.settled)
	}
}
