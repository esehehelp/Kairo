package executor

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
)

type snapshotRun struct {
	t        *testing.T
	from, to string
	dir      string
	packs    []packResult
	ids      []string
}

func newSnapshotRun(t *testing.T) *snapshotRun {
	t.Helper()
	base := t.TempDir()
	r := &snapshotRun{t: t, from: filepath.Join(base, "from"), to: filepath.Join(base, "to")}
	if err := os.MkdirAll(r.to, 0o755); err != nil {
		t.Fatal(err)
	}
	dir, err := localStoreFS{}.CreateKind(context.Background(), r.from, kindOutput, "exe_run")
	if err != nil {
		t.Fatal(err)
	}
	r.dir = dir
	return r
}

func (r *snapshotRun) write(name, body string, at time.Time) {
	r.t.Helper()
	p := filepath.Join(r.dir, filepath.FromSlash(name))
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		r.t.Fatal(err)
	}
	if err := os.Chtimes(p, at, at); err != nil {
		r.t.Fatal(err)
	}
}

func (r *snapshotRun) pack(since time.Time) packResult {
	r.t.Helper()
	var previous []string
	if len(r.packs) > 0 {
		previous = r.packs[len(r.packs)-1].present
	}
	id := "obj_s" + string(rune('1'+len(r.packs)))
	res, err := localStoreFS{}.PackSince(context.Background(), r.from, kindOutput, "exe_run", id, since, previous)
	if err != nil {
		r.t.Fatal(err)
	}
	r.packs, r.ids = append(r.packs, res), append(r.ids, id)
	return res
}

func (r *snapshotRun) restored() string {
	r.t.Helper()
	var logs bytes.Buffer
	e := storesExecutor(r.t, &fakeFetches{}, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "from", Class: machine.StoreDurable, Root: r.from}, fs: localStoreFS{}, usable: true},
		{decl: machine.Store{ID: "to", Class: machine.StoreVolatile, Root: r.to}, fs: localStoreFS{}, usable: true},
	}
	src := store.CopySource{Local: true, StoreID: "from", Root: r.from}
	last := len(r.packs) - 1
	head := store.FetchOrder{ObjectID: r.ids[last], StoreID: "to", Root: r.to, PackBytes: r.packs[last].packBytes, ContentBytes: r.packs[last].contentBytes,
		PackSHA256: r.packs[last].packSHA256, ManifestSHA256: r.packs[last].manifestHash, Source: src, PresentListed: true}
	for i := 0; i < last; i++ {
		p := r.packs[i]
		head.Chain = append(head.Chain, store.FetchPart{ObjectID: r.ids[i], PackBytes: p.packBytes, ContentBytes: p.contentBytes, PackSHA256: p.packSHA256, ManifestSHA256: p.manifestHash, Source: src})
	}
	made, err := e.storeWork().fetchOne(context.Background(), e.storeWork().stores[1], head, map[string]servedStore{"from": e.storeWork().stores[0]})
	if err != nil {
		r.t.Fatalf("chain not brought: %v\n%s", err, logs.String())
	}
	return made.Path
}

func (r *snapshotRun) holds(dir string, want map[string]string, gone ...string) {
	r.t.Helper()
	for name, body := range want {
		if got, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name))); err != nil || string(got) != body {
			r.t.Fatalf("%s: %q %v", name, got, err)
		}
	}
	for _, name := range gone {
		if exists(filepath.Join(dir, filepath.FromSlash(name))) {
			r.t.Fatalf("%s brought", name)
		}
	}
}

func TestAFileRenamedInWithAnOldTimeIsInTheNextSnapshot(t *testing.T) {
	for _, exfat := range []bool{false, true} {
		t.Run(map[bool]string{false: "change time", true: "no change time"}[exfat], func(t *testing.T) {
			if exfat {
				mtimeOnly(t)
			}
			r := newSnapshotRun(t)
			old := time.Now().Add(-3 * time.Hour)
			r.write("train.log", "step 5", old)
			r.write("last.pt", "the weights", old)
			r.pack(time.Time{})
			since := time.Now()
			time.Sleep(20 * time.Millisecond)
			if err := os.Rename(filepath.Join(r.dir, "last.pt"), filepath.Join(r.dir, "prev.pt")); err != nil {
				t.Fatal(err)
			}
			r.pack(since)
			r.holds(r.restored(), map[string]string{"prev.pt": "the weights", "train.log": "step 5"}, "last.pt")
		})
	}
}

func TestAFileReplacedByAnOlderOneIsInTheNextSnapshot(t *testing.T) {
	r := newSnapshotRun(t)
	old := time.Now().Add(-3 * time.Hour)
	r.write("model.pt", "version one", old)
	r.pack(time.Time{})
	r.write("model.pt.tmp", "version two", old.Add(-time.Hour))
	since := time.Now()
	time.Sleep(20 * time.Millisecond)
	if err := os.Rename(filepath.Join(r.dir, "model.pt.tmp"), filepath.Join(r.dir, "model.pt")); err != nil {
		t.Fatal(err)
	}
	r.pack(since)
	r.holds(r.restored(), map[string]string{"model.pt": "version two"}, "model.pt.tmp")
}

func TestARunSnapshotIsPackedWholeUnlessThePreviousOnesListIsKeptHere(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "volatile")
	fake := &fakePacks{fakeOutputs: &fakeOutputs{fakeScratch: &fakeScratch{fakeStores: &fakeStores{}}}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}}
	dir, err := (localStoreFS{}).CreateKind(ctx, root, kindOutput, "exe_run")
	if err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-3 * time.Hour)
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("first"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(dir, "a.txt"), old, old); err != nil {
		t.Fatal(err)
	}
	order := func(n int, since, previous string) store.PackOrder {
		return store.PackOrder{ObjectID: fmt.Sprintf("obj_s%d", n), Kind: store.ObjectRunSnapshot, SourceID: fmt.Sprintf("exe_run~%d", n), StoreID: "c-scratch", Root: root, Since: since, Previous: previous}
	}
	packed := func(o store.PackOrder) int64 {
		t.Helper()
		fake.orders = []store.PackOrder{o}
		e.storeWork().packDue(ctx)
		if len(fake.made) == 0 || fake.made[len(fake.made)-1].ObjectID != o.ObjectID {
			t.Fatalf("%s not packed: %v\n%s", o.ObjectID, fake.problems, logs.String())
		}
		return fake.made[len(fake.made)-1].Files
	}
	if n := packed(order(1, "", "")); n != 1 {
		t.Fatalf("first snapshot: %d files", n)
	}
	since := time.Now().UTC().Format(time.RFC3339Nano)
	time.Sleep(20 * time.Millisecond)
	if err := os.WriteFile(filepath.Join(dir, "b.txt"), []byte("second"), 0o644); err != nil {
		t.Fatal(err)
	}
	if n := packed(order(2, since, "obj_s1")); n != 1 {
		t.Fatalf("a snapshot after one whose list is kept: %d files, want 1", n)
	}
	if n := packed(order(3, since, "obj_elsewhere")); n != 2 {
		t.Fatalf("a snapshot after one whose list is not kept here: %d files, want 2", n)
	}
	superseded := order(4, since, "obj_s3")
	superseded.Superseded = true
	fake.orders = []store.PackOrder{superseded}
	e.storeWork().packDue(ctx)
	if exists(filepath.Join(root, packsDirName, snapshotListName("exe_run"))) {
		t.Fatal("the run's kept list stayed once its output was packed")
	}
}
