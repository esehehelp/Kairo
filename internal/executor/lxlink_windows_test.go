//go:build windows

package executor

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

// makeLXLink makes path a WSL symbolic link to target, as a Linux container's
// ln -s on an NTFS drive does (skipped where the filesystem takes no such
// reparse point).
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

// A WSL symbolic link (Go takes it for an irregular file) is packed as the
// link it is, and a store moved to another filesystem keeps it a link: a
// venv whose bin/python went missing in either was broken (windows-f's
// move, 2026-11-29).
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
	if err := copyTree(from, partial, &storeCopy{}); err != nil {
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
