package executor

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTheContainersResolvConfIsWrittenOrPutOverWhenItCannotBe(t *testing.T) {
	dir := t.TempDir()
	path, staged := filepath.Join(dir, "resolv.conf"), filepath.Join(dir, "staged")
	if err := os.WriteFile(path, []byte("nameserver 192.0.2.53\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := nameserverFirst(path, staged, "10.210.0.1"); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(path); string(got) != "nameserver 10.210.0.1\nnameserver 192.0.2.53\n" {
		t.Fatalf("resolv.conf %q", got)
	}
	if _, err := os.Stat(staged); !os.IsNotExist(err) {
		t.Fatalf("staged though the file was written: %v", err)
	}
}
