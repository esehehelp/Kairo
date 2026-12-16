package executor

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestOnlyADirectoryOnlyRootMayWriteIsMountedOn(t *testing.T) {
	for _, c := range []struct {
		mode, uid uint32
		ok        bool
	}{
		{unix.S_IFDIR | 0o755, 0, true},
		{unix.S_IFDIR | 0o700, 0, true},
		{unix.S_IFDIR | 0o1777, 0, true},
		{unix.S_IFDIR | 0o775, 0, false},
		{unix.S_IFDIR | 0o757, 0, false},
		{unix.S_IFDIR | 0o755, 1000, false},
		{unix.S_IFLNK | 0o777, 0, false},
	} {
		if got := rootOwnedDir(unix.Stat_t{Mode: c.mode, Uid: c.uid}); got != c.ok {
			t.Fatalf("mode %o uid %d: %v", c.mode, c.uid, got)
		}
	}
}

func TestTheSecretsLockKeepsAMountChangeApartFromDeliveries(t *testing.T) {
	saved := secretsRoot
	t.Cleanup(func() { secretsRoot = saved })
	secretsRoot = filepath.Join(t.TempDir(), "kairo", "secrets")
	unlock, err := lockSecretsFile(true)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan error, 1)
	go func() {
		release, err := lockSecretsFile(false)
		if err == nil {
			release()
		}
		got <- err
	}()
	select {
	case err := <-got:
		t.Fatalf("shared while held exclusively: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	unlock()
	if err := <-got; err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(filepath.Dir(secretsRoot), "secrets.lock")); err != nil {
		t.Fatalf("lock file: %v", err)
	}
}
