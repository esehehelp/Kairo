package executor

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"kairo/internal/machine"
)

func TestACopiedStoreKeepsItsDirectoryModesAndLinks(t *testing.T) {
	dir := t.TempDir()
	from, partial := filepath.Join(dir, "from"), filepath.Join(dir, "to"+movePartialSuffix)
	private := filepath.Join(from, "outputs", "exe_1")
	if err := os.MkdirAll(private, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(private, "model.bin"), []byte("weights"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("model.bin", filepath.Join(private, "latest")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(private, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := copyTree(machine.Store{ID: "s"}, from, partial, &storeCopy{}); err != nil {
		t.Fatal(err)
	}
	copied := filepath.Join(partial, "outputs", "exe_1")
	if info, err := os.Stat(copied); err != nil || info.Mode().Perm() != 0o750 {
		t.Fatalf("directory: %v %v", info, err)
	}
	if info, err := os.Stat(filepath.Join(copied, "model.bin")); err != nil || info.Mode().Perm() != 0o640 {
		t.Fatalf("file: %v %v", info, err)
	}
	if target, err := os.Readlink(filepath.Join(copied, "latest")); err != nil || target != "model.bin" {
		t.Fatalf("link: %q %v", target, err)
	}
}

func crossDeviceMove(t *testing.T, decl machine.Store) servedStore {
	t.Helper()
	saved := renameStore
	t.Cleanup(func() { renameStore = saved })
	renameStore = func(oldpath, newpath string) error {
		if oldpath == decl.MovedFrom {
			return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: errCrossDevice}
		}
		return os.Rename(oldpath, newpath)
	}
	refresh := moveRefresher(t)
	s := refresh(decl)
	for deadline := time.Now().Add(20 * time.Second); !s.usable && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if s = refresh(decl); strings.Contains(s.problem, "cannot be copied") || strings.Contains(s.problem, "no copy this move made") {
			break
		}
	}
	return s
}

func TestAStagingDirectoryIsRemovedOnlyWithAMarkerOfItsOwn(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: testFilesystem(dir), MovedFrom: from}
	if err := os.MkdirAll(from, 0o755); err != nil {
		t.Fatal(err)
	}
	staging := to + movePartialSuffix
	if err := os.MkdirAll(filepath.Join(staging, "keep"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(from, storeMoveMarker), filepath.Join(staging, storeMoveMarker)); err != nil {
		t.Fatal(err)
	}
	s := crossDeviceMove(t, decl)
	if s.usable || !strings.Contains(s.problem, "no copy this move made") {
		t.Fatalf("a staging directory whose marker is no file of its own: %+v", s)
	}
	if _, err := os.Stat(filepath.Join(staging, "keep")); err != nil {
		t.Fatalf("what was in the staging directory was removed: %v", err)
	}
}

func TestACopyRefusesFilesItCannotCopy(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: testFilesystem(dir), MovedFrom: from}
	if err := os.MkdirAll(filepath.Join(from, "scratch"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(from, "scratch", "pipe"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := crossDeviceMove(t, decl)
	if s.usable || !strings.Contains(s.problem, "cannot be copied") {
		t.Fatalf("a store with a named pipe was copied without it: %+v", s)
	}
	if _, err := os.Stat(to); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a copy that left something out was published: %v", err)
	}
}

func TestADirectorySyncAFilesystemDoesNotOfferIsNoFailure(t *testing.T) {
	for _, err := range []error{syscall.EINVAL, syscall.EOPNOTSUPP, &os.PathError{Op: "sync", Path: "/x", Err: syscall.EINVAL}} {
		if !dirSyncUnsupported(err) {
			t.Fatalf("%v taken for a failure", err)
		}
	}
	if dirSyncUnsupported(syscall.EIO) {
		t.Fatal("an I/O error taken for a sync the filesystem does not offer")
	}
}

func TestAStoreWithAReadOnlyRootIsCopiedAndSaysItIsDone(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into read-only directories")
	}
	dir := t.TempDir()
	from, to := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	decl := machine.Store{ID: "d", Class: machine.StoreVolatile, Node: "node", Root: to, Filesystem: testFilesystem(dir), MovedFrom: from}
	if err := os.MkdirAll(filepath.Join(from, "outputs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(from, storeMoveMarker), []byte(storeMoveMarkerBody(decl)), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(from, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(from, 0o755)
		_ = os.Chmod(to, 0o755)
		_ = os.Chmod(to+movePartialSuffix, 0o755)
	})
	saved := renameStore
	t.Cleanup(func() { renameStore = saved })
	renameStore = func(oldpath, newpath string) error {
		if oldpath == from {
			return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: errCrossDevice}
		}
		return os.Rename(oldpath, newpath)
	}
	refresh := moveRefresher(t)
	done := filepath.Join(to, storeMoveDone)
	s := refresh(decl)
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if _, err := os.Lstat(done); err == nil {
			break
		}
		s = refresh(decl)
	}
	if body, err := os.ReadFile(done); err != nil || string(body) != storeMoveMarkerBody(decl) {
		t.Fatalf("the copy of a store whose root is read-only did not finish: %q %v (%+v)", body, err, s)
	}
	if info, err := os.Stat(to); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("the new root's mode: %v %v", info, err)
	}
}
