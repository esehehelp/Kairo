package executor

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"kairo/internal/machine"
)

func makeLXLink(t *testing.T, path, target string) {
	t.Helper()
	data := make([]byte, 12+len(target))
	binary.LittleEndian.PutUint32(data, ioReparseTagLXSymlink)
	binary.LittleEndian.PutUint16(data[4:], uint16(4+len(target)))
	binary.LittleEndian.PutUint32(data[8:], 2)
	copy(data[12:], target)
	if err := setReparse(path, data); err != nil {
		t.Skipf("no WSL symbolic link here: %v", err)
	}
}

func TestAWSLSymbolicLinkIsALink(t *testing.T) {
	dir := t.TempDir()
	from := filepath.Join(dir, "from")
	bin := filepath.Join(from, "cache", "venv", "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	makeLXLink(t, filepath.Join(bin, "python"), "/usr/local/bin/python3")
	if err := os.WriteFile(filepath.Join(bin, "activate"), []byte("# venv"), 0o644); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(filepath.Join(bin, "python"))
	if err != nil || info.Mode()&os.ModeIrregular == 0 || !isLink(info) {
		t.Fatalf("a WSL link reads as %v %v", info, err)
	}
	root, err := os.OpenRoot(from)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if target, ok := symlinkTarget(root, "cache/venv/bin/python", info); !ok || target != "/usr/local/bin/python3" {
		t.Fatalf("its target %q %v", target, ok)
	}
	plain, err := os.Lstat(filepath.Join(bin, "activate"))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := symlinkTarget(root, "cache/venv/bin/activate", plain); ok {
		t.Fatal("a file taken for a link")
	}

	partial := filepath.Join(dir, "to.partial")
	if err := copyTree(machine.Store{ID: "s"}, from, partial, &storeCopy{}); err != nil {
		t.Fatal(err)
	}
	copied, err := os.Lstat(filepath.Join(partial, "cache", "venv", "bin", "python"))
	if err != nil || copied.Mode()&os.ModeIrregular == 0 {
		t.Fatalf("the copy's link %v %v", copied, err)
	}
	to, err := os.OpenRoot(partial)
	if err != nil {
		t.Fatal(err)
	}
	defer to.Close()
	if target, ok := symlinkTarget(to, "cache/venv/bin/python", copied); !ok || target != "/usr/local/bin/python3" {
		t.Fatalf("the copy's link points at %q %v", target, ok)
	}
}
