package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
)

func TestAStoreIsNotMovedFromADirectoryThatIsNotTheOneItWasSeenAt(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "mnt-disk"), filepath.Join(dir, "_kairo-volatile")
	if err := os.MkdirAll(from, 0o755); err != nil {
		t.Fatal(err)
	}
	seen, ok := dirIdentity(from)
	if !ok {
		t.Skip("no directory identity here")
	}
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: testFilesystem(dir), MovedFrom: from, MoveIdentity: "another:directory"}
	fake := &fakeStores{stores: []machine.Store{decl}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().storesAt = time.Time{}
	e.storeWork().refreshStores(context.Background())
	served := e.storeWork().servedStores()
	if len(served) != 1 || served[0].usable || !strings.Contains(served[0].problem, "not the one the store was last seen at") {
		t.Fatalf("served %+v", served)
	}
	if _, err := os.Stat(filepath.Join(from, storeMoveMarker)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the move's marker was written into the wrong directory: %v", err)
	}
	if _, err := os.Stat(to); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("moved: %v", err)
	}
	decl.MoveIdentity = seen
	fake.mu.Lock()
	fake.stores = []machine.Store{decl}
	fake.mu.Unlock()
	e.storeWork().storesAt = time.Time{}
	e.storeWork().refreshStores(context.Background())
	if _, err := os.Stat(filepath.Join(to, storeMoveMarker)); err != nil {
		t.Fatalf("not moved from the directory it was seen at: %v %+v", err, e.storeWork().servedStores())
	}
}

func TestAStoreCopyThatMissedAWriteIsBegunAgain(t *testing.T) {
	saved := storeCopied
	t.Cleanup(func() { storeCopied = saved })
	dir := t.TempDir()
	from := filepath.Join(dir, "from")
	if err := os.MkdirAll(filepath.Join(from, "intake"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(from, "intake", "a"), []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		name   string
		change func()
	}{
		{"added", func() { _ = os.WriteFile(filepath.Join(from, "intake", "b"), []byte("b"), 0o644) }},
		{"grown", func() { _ = os.WriteFile(filepath.Join(from, "intake", "a"), []byte("aa"), 0o644) }},
		{"removed", func() { _ = os.Remove(filepath.Join(from, "intake", "b")) }},
	} {
		name, change := step.name, step.change
		storeCopied = func(string) { change() }
		partial := filepath.Join(dir, name+movePartialSuffix)
		if err := copyTree(machine.Store{ID: "s"}, from, partial, &storeCopy{}); err == nil {
			t.Fatalf("%s: a copy that missed a write was taken", name)
		}
	}
	storeCopied = func(string) {}
	if err := copyTree(machine.Store{ID: "s"}, from, filepath.Join(dir, "still"+movePartialSuffix), &storeCopy{}); err != nil {
		t.Fatalf("a copy of a tree no one writes: %v", err)
	}
}
