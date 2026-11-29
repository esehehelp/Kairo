package executor

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
)

// A store moved where no rename reaches (another filesystem) is copied there
// in the background, then renamed into place, its files with their contents
// and mtimes, the move's marker with them; the old root is left as it was. A
// directory where the copy goes that this move did not make is not removed.
func TestAStoreMovedToAnotherFilesystemIsCopied(t *testing.T) {
	saved := renameStore
	defer func() { renameStore = saved }()
	dir := t.TempDir()
	from, to := filepath.Join(dir, "f-volatile"), filepath.Join(dir, "d-volatile")
	// the root's rename crosses filesystems; the copy's, within one, does not
	renameStore = func(oldpath, newpath string) error {
		if oldpath == from {
			return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: errCrossDevice}
		}
		return os.Rename(oldpath, newpath)
	}
	mtime := time.Date(2026, 11, 28, 17, 21, 8, 123456700, time.UTC)
	files := map[string]string{
		"outputs/exe_1/.kairo-output":   "exe_1",
		"outputs/exe_1/ckpt/step_10.pt": strings.Repeat("w", 300000),
		"cache/scp_1/uv/x.whl":          "wheel",
		"scratch/att_1/empty":           "",
	}
	for name, body := range files {
		p := filepath.Join(from, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	// a raw view's file: another name of a raw file, kept as one
	view := filepath.Join(from, "views", "rv_1", "x.whl")
	if err := os.MkdirAll(filepath.Dir(view), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(from, "cache", "scp_1", "uv", "x.whl"), view); err != nil {
		t.Fatal(err)
	}
	decl := machine.Store{ID: "f", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: testFilesystem(dir), MovedFrom: from}
	fake := &fakeStores{}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	refresh := func() servedStore {
		t.Helper()
		fake.mu.Lock()
		fake.stores = []machine.Store{decl}
		fake.mu.Unlock()
		e.storeWork().storesAt = time.Time{}
		e.storeWork().refreshStores(context.Background())
		return e.storeWork().servedStores()[0]
	}
	s := refresh()
	if s.usable || !strings.Contains(s.problem, "another filesystem") {
		t.Fatalf("copying: %+v", s)
	}
	deadline := time.Now().Add(30 * time.Second)
	for !s.usable && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		s = refresh()
	}
	if !s.usable || s.movedFrom != from {
		t.Fatalf("copied: %+v\n%s", s, logs.String())
	}
	for name, body := range files {
		p := filepath.Join(to, filepath.FromSlash(name))
		got, err := os.ReadFile(p)
		if err != nil || string(got) != body {
			t.Fatalf("%s: %d bytes, %v", name, len(got), err)
		}
		if info, err := os.Stat(p); err != nil || !info.ModTime().Equal(mtime) {
			t.Fatalf("%s mtime %v, want %v (%v)", name, info.ModTime(), mtime, err)
		}
		if _, err := os.Stat(filepath.Join(from, filepath.FromSlash(name))); err != nil {
			t.Fatalf("the old root lost %s: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(to, storeMoveMarker)); err != nil {
		t.Fatalf("the move's marker: %v", err)
	}
	a, errA := os.Stat(filepath.Join(to, "cache", "scp_1", "uv", "x.whl"))
	b, errB := os.Stat(filepath.Join(to, "views", "rv_1", "x.whl"))
	if errA != nil || errB != nil || !os.SameFile(a, b) {
		t.Fatalf("the hard link was not kept as one: %v %v", errA, errB)
	}
	if _, err := os.Stat(to + movePartialSuffix); !os.IsNotExist(err) {
		t.Fatalf("the partial copy is left: %v", err)
	}

	// a directory where the copy goes, not this move's: not removed
	other := machine.Store{ID: "g", Class: machine.StoreVolatile, Node: "node", Root: filepath.Join(dir, "g-new"), Filesystem: testFilesystem(dir), MovedFrom: filepath.Join(dir, "g-old")}
	if err := os.MkdirAll(filepath.Join(dir, "g-old"), 0o755); err != nil {
		t.Fatal(err)
	}
	stranger := filepath.Join(dir, "g-new"+movePartialSuffix)
	if err := os.MkdirAll(filepath.Join(stranger, "keep"), 0o755); err != nil {
		t.Fatal(err)
	}
	renameStore = func(string, string) error { return &os.LinkError{Op: "rename", Err: errCrossDevice} }
	decl = other
	refresh()
	for deadline = time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if s = refresh(); strings.Contains(s.problem, "no copy this move made") {
			break
		}
	}
	if s.usable || !strings.Contains(s.problem, "no copy this move made") {
		t.Fatalf("a stranger where the copy goes: %+v", s)
	}
	if _, err := os.Stat(filepath.Join(stranger, "keep")); err != nil {
		t.Fatalf("what was there was removed: %v", err)
	}
}
