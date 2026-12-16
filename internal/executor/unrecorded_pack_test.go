package executor

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestAnIdentityOnlyPackClaimsNoRoomForItsOutputsBytes(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "volatile")
	fake := &fakePacks{fakeOutputs: &fakeOutputs{fakeScratch: &fakeScratch{fakeStores: &fakeStores{}}}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "f-volatile", Class: machine.StoreVolatile, Root: root}, fs: fixedFree{free: 20 << 30}, usable: true},
	}
	out, err := (localStoreFS{}).CreateKind(ctx, root, kindOutput, "exe_fetch")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, "model.safetensors"), []byte("weights"), 0o644); err != nil {
		t.Fatal(err)
	}
	huge := int64(510 << 30)
	fake.orders = []store.PackOrder{{ObjectID: "obj_temporal", Kind: store.ObjectOutput, SourceID: "exe_fetch", StoreID: "f-volatile", Root: root, Bytes: &huge, Identity: true}}
	e.storeWork().packDue(ctx)
	if p := fake.problems["obj_temporal"]; p != "" {
		t.Fatalf("an identity-only pack was refused: %q", p)
	}
	if len(fake.made) != 1 || !fake.made[0].Identity || fake.made[0].PackPath != "" || fake.made[0].Files != 1 {
		t.Fatalf("made: %+v", fake.made)
	}
}

func TestAnUnrecordedPackIsRemovedBeforeThePackIsMadeAgain(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "volatile")
	fake := &fakePacks{fakeOutputs: &fakeOutputs{fakeScratch: &fakeScratch{fakeStores: &fakeStores{}}}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "f-volatile", Class: machine.StoreVolatile, Root: root}, fs: fixedFree{free: 1 << 20}, usable: true},
	}
	if _, err := (localStoreFS{}).CreateKind(ctx, root, kindOutput, "exe_long"); err != nil {
		t.Fatal(err)
	}
	packs := filepath.Join(root, packsDirName)
	if err := os.MkdirAll(packs, 0o755); err != nil {
		t.Fatal(err)
	}
	left := func(objectID string, names ...string) {
		t.Helper()
		for _, n := range names {
			if err := os.WriteFile(filepath.Join(packs, objectID+n), []byte("left by an executor stopped before it recorded the pack"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	gone := func(objectID string, names ...string) {
		t.Helper()
		for _, n := range names {
			if _, err := os.Stat(filepath.Join(packs, objectID+n)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("%s%s still there: %v", objectID, n, err)
			}
		}
	}
	left("obj_out", packSuffix, packSuffix+partialSuffix)
	left("obj_snap", packSuffix, packSuffix+manifestSuffix, packSuffix+stageSuffix)
	left("obj_old", packSuffix, packSuffix+manifestSuffix)
	big := int64(1 << 30)
	fake.orders = []store.PackOrder{
		{ObjectID: "obj_out", Kind: store.ObjectOutput, SourceID: "exe_long", StoreID: "f-volatile", Root: root, Bytes: &big},
		{ObjectID: "obj_snap", Kind: store.ObjectRunSnapshot, SourceID: "exe_long~2", StoreID: "f-volatile", Root: root},
		{ObjectID: "obj_old", Kind: store.ObjectRunSnapshot, SourceID: "exe_long~1", StoreID: "f-volatile", Root: root, Superseded: true},
	}
	if err := os.WriteFile(filepath.Join(root, "outputs", "exe_long", "shard"), make([]byte, 2<<20), 0o644); err != nil {
		t.Fatal(err)
	}
	e.storeWork().packDue(ctx)
	if p := fake.problems["obj_out"]; !strings.Contains(p, "bytes free") {
		t.Fatalf("problem told for a pack too big for its store: %q", p)
	}
	if p := fake.problems["obj_snap"]; !strings.Contains(p, "bytes free") {
		t.Fatalf("problem told for a run snapshot too big for its store: %q", p)
	}
	gone("obj_out", packSuffix, packSuffix+partialSuffix)
	gone("obj_snap", packSuffix, packSuffix+stageSuffix)
	gone("obj_old", packSuffix, packSuffix+manifestSuffix)
	if len(fake.abandoned) != 1 || fake.abandoned[0] != "obj_old" || len(fake.made) != 0 {
		t.Fatalf("abandoned %v, made %+v", fake.abandoned, fake.made)
	}
}

func TestAnIdentityOnlyImportHashesAFileStillBeingWrittenWithoutStagingIt(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "volatile")
	src := filepath.Join(t.TempDir(), "weights")
	if err := os.MkdirAll(src, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "model.safetensors"), []byte("weights just written"), 0o644); err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(root, packsDirName, "obj_imp"+packSuffix+stageSuffix)
	if err := os.MkdirAll(stage, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "blocks"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := (localStoreFS{}).IdentifyDir(ctx, root, src, "obj_imp")
	if err != nil {
		t.Fatalf("an identity-only import of a file still being written: %v", err)
	}
	if res.files != 1 || res.packPath != "" || !strings.Contains(res.listBody, "model.safetensors\t20\t") {
		t.Fatalf("identity: files %d, pack %q, list %q", res.files, res.packPath, res.listBody)
	}
}
