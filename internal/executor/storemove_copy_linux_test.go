//go:build linux

package executor

import (
	"os"
	"path/filepath"
	"testing"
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
	if err := copyTree(from, partial, &storeCopy{}); err != nil {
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
