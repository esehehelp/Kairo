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

func TestAStoreBeingMovedIsRenamedOnceNothingUsesIt(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "kairo-store"), filepath.Join(dir, "_kairo-volatile")
	if err := os.MkdirAll(filepath.Join(from, "scratch", "att_1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(from, "scratch", "att_1", "kept.txt"), []byte("k"), 0o644); err != nil {
		t.Fatal(err)
	}
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: testFilesystem(dir), MovedFrom: from}
	fake := &fakeStores{}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	refresh := func(d machine.Store) servedStore {
		t.Helper()
		fake.mu.Lock()
		fake.stores = []machine.Store{d}
		fake.mu.Unlock()
		e.storeWork().storesAt = time.Time{}
		e.storeWork().refreshStores(context.Background())
		served := e.storeWork().servedStores()
		if len(served) != 1 {
			t.Fatalf("served %+v", served)
		}
		return served[0]
	}

	waiting := decl
	waiting.MoveWait = "1 execution(s) using it hold a lease"
	s := refresh(waiting)
	if s.usable || !strings.Contains(s.problem, "once nothing uses it there") || s.movedFrom != "" {
		t.Fatalf("waiting: %+v", s)
	}
	if _, err := os.Stat(to); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the new root was made while waiting: %v", err)
	}
	if obs := e.storeWork().observeStore(context.Background(), s); obs.Usable || obs.MovedFrom != "" {
		t.Fatalf("waiting observation: %+v", obs)
	}

	s = refresh(decl)
	if !s.usable || s.movedFrom != from {
		t.Fatalf("moved: %+v\n%s", s, logs.String())
	}
	if _, err := os.Stat(from); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the old root is still there: %v", err)
	}
	if body, err := os.ReadFile(filepath.Join(to, "scratch", "att_1", "kept.txt")); err != nil || string(body) != "k" {
		t.Fatalf("what was in the store: %q %v", body, err)
	}
	if obs := e.storeWork().observeStore(context.Background(), s); !obs.Usable || obs.MovedFrom != from || obs.Root != to {
		t.Fatalf("moved observation: %+v", obs)
	}
	if s = refresh(decl); !s.usable || s.movedFrom != from {
		t.Fatalf("moved, asked again: %+v", s)
	}

	recorded := decl
	recorded.MovedFrom = ""
	if s = refresh(recorded); !s.usable || s.movedFrom != "" {
		t.Fatalf("recorded: %+v", s)
	}
	if _, err := os.Stat(filepath.Join(to, storeMoveMarker)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the marker is kept once the move is recorded: %v", err)
	}

	other := filepath.Join(dir, "other")
	if err := os.Mkdir(other, 0o755); err != nil {
		t.Fatal(err)
	}
	stray := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: other, Filesystem: testFilesystem(dir), MovedFrom: to}
	if s = refresh(stray); s.usable || !strings.Contains(s.problem, "was not moved there by Kairo") {
		t.Fatalf("a root there already: %+v", s)
	}
	if _, err := os.Stat(to); err != nil {
		t.Fatalf("the store was moved onto a root there already: %v", err)
	}

	gone := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: filepath.Join(dir, "new"), Filesystem: testFilesystem(dir), MovedFrom: filepath.Join(dir, "absent")}
	if s = refresh(gone); s.usable || s.problem == "" {
		t.Fatalf("neither root there: %+v", s)
	}
	if _, err := os.Stat(filepath.Join(dir, "new")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a root was made for a store with nothing to move: %v", err)
	}
}

func moveRefresher(t *testing.T) func(machine.Store) servedStore {
	t.Helper()
	fake := &fakeStores{}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	return func(d machine.Store) servedStore {
		t.Helper()
		fake.mu.Lock()
		fake.stores = []machine.Store{d}
		fake.mu.Unlock()
		e.storeWork().storesAt = time.Time{}
		e.storeWork().refreshStores(context.Background())
		served := e.storeWork().servedStores()
		if len(served) != 1 {
			t.Fatalf("served %+v", served)
		}
		return served[0]
	}
}

func TestAStoreCopiedOnlyInPartToItsNewRootIsNotTakenForMoved(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: testFilesystem(dir), MovedFrom: from}
	for _, root := range []string{from, to} {
		if err := os.MkdirAll(root, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, storeMoveMarker), []byte(storeMoveMarkerBody(decl)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(from, "kept.txt"), []byte("k"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := moveRefresher(t)(decl)
	if s.usable || !strings.Contains(s.problem, "no copy was finished") {
		t.Fatalf("a new root that holds only the marker of the move is taken for the moved store: %+v", s)
	}
	if _, err := os.Stat(filepath.Join(from, "kept.txt")); err != nil {
		t.Fatalf("the old root lost what was in it: %v", err)
	}
}

func TestAStoreIsNotMovedUnderADirectoryOffItsDeclaredFilesystem(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	if err := os.MkdirAll(from, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(from, "kept.txt"), []byte("k"), 0o644); err != nil {
		t.Fatal(err)
	}
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: otherFilesystem(), MovedFrom: from}
	s := moveRefresher(t)(decl)
	if s.usable || !strings.Contains(s.problem, "being moved to") {
		t.Fatalf("a store moved under a directory off its filesystem (a disk not mounted): %+v", s)
	}
	if _, err := os.Stat(filepath.Join(from, "kept.txt")); err != nil {
		t.Fatalf("the store left its old root before its new one was checked: %v", err)
	}
	if _, err := os.Stat(to); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a new root was made off the declared filesystem: %v", err)
	}
}

func TestAFileNamedLikeTheMoveMarkerIsKeptUnlessItIsThisStoresMarker(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "store")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: root, Filesystem: testFilesystem(dir)}
	marker := filepath.Join(root, storeMoveMarker)
	if err := os.WriteFile(marker, []byte("someone else's file"), 0o644); err != nil {
		t.Fatal(err)
	}
	lookalike := storeMoveHeader + "\nstore\td\nsomething else\n"
	if err := os.WriteFile(filepath.Join(root, storeMoveDone), []byte(lookalike), 0o644); err != nil {
		t.Fatal(err)
	}
	refresh := moveRefresher(t)
	refresh(decl)
	if body, err := os.ReadFile(marker); err != nil || string(body) != "someone else's file" {
		t.Fatalf("a file that is no marker of a move was removed: %q %v", body, err)
	}
	if body, err := os.ReadFile(filepath.Join(root, storeMoveDone)); err != nil || string(body) != lookalike {
		t.Fatalf("a file that only begins like a marker of this store was removed: %q %v", body, err)
	}
	moved := decl
	moved.MovedFrom = filepath.Join(dir, "before")
	for _, name := range []string{storeMoveMarker, storeMoveDone} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(storeMoveMarkerBody(moved)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	refresh(decl)
	for _, name := range []string{storeMoveMarker, storeMoveDone} {
		if _, err := os.Stat(filepath.Join(root, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("this store's %s is kept once the move is recorded: %v", name, err)
		}
	}
}

func TestAStoreRenamedIntoPlaceIsTakenForMovedAfterItsOldRootIsMadeAgain(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	if err := os.MkdirAll(from, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(from, "kept.txt"), []byte("k"), 0o644); err != nil {
		t.Fatal(err)
	}
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: testFilesystem(dir), MovedFrom: from}
	refresh := moveRefresher(t)
	if s := refresh(decl); !s.usable {
		t.Fatalf("moved: %+v", s)
	}
	if err := os.Mkdir(from, 0o755); err != nil {
		t.Fatal(err)
	}
	if s := refresh(decl); !s.usable || s.movedFrom != from {
		t.Fatalf("a store renamed into place is refused once something made its old root again: %+v", s)
	}
}

func TestAStoreWhoseRootHoldsADirectoryNamedLikeTheDoneFileIsNotCopied(t *testing.T) {
	saved := renameStore
	defer func() { renameStore = saved }()
	dir := t.TempDir()
	from, to := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	if err := os.MkdirAll(filepath.Join(from, storeMoveDone), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(from, storeMoveDone, "x"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	renameStore = func(oldpath, newpath string) error {
		if oldpath == from {
			return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: errCrossDevice}
		}
		return os.Rename(oldpath, newpath)
	}
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: testFilesystem(dir), MovedFrom: from}
	refresh := moveRefresher(t)
	s := refresh(decl)
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline) && !strings.Contains(s.problem, "no file of Kairo's"); time.Sleep(20 * time.Millisecond) {
		s = refresh(decl)
	}
	if s.usable || !strings.Contains(s.problem, "no file of Kairo's") {
		t.Fatalf("a root holding a directory named like the done file: %+v", s)
	}
}
