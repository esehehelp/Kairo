package executor

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestChownTreeHandsTheAttemptUserAllOfTheTree(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root to change owners")
	}
	base := t.TempDir()
	root, outside := filepath.Join(base, "cache"), filepath.Join(base, "outside")
	for _, d := range []string{filepath.Join(root, "a", "b"), outside} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	m := idMap{uid: 100000, gid: 100000, uidLen: 65536, gidLen: 65536}
	write := func(p string, uid int) {
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(p, uid, uid); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(root, "a", "host"), 0)
	write(filepath.Join(root, "a", "root"), 100000)
	write(filepath.Join(root, "a", "b", "mine"), 165534)
	write(filepath.Join(outside, "secret"), 0)
	if err := os.Symlink(outside, filepath.Join(root, "a", "link")); err != nil {
		t.Fatal(err)
	}
	if err := chownTree(root, m.toAttemptUser); err != nil {
		t.Fatal(err)
	}
	owner := func(p string) uint32 {
		var st syscall.Stat_t
		if err := syscall.Lstat(p, &st); err != nil {
			t.Fatal(err)
		}
		return st.Uid
	}
	for p, want := range map[string]uint32{
		root: 101000, filepath.Join(root, "a"): 101000, filepath.Join(root, "a", "host"): 101000, filepath.Join(root, "a", "root"): 101000,
		filepath.Join(root, "a", "b", "mine"): 101000, filepath.Join(root, "a", "link"): 101000,
		outside: 0, filepath.Join(outside, "secret"): 0,
	} {
		if got := owner(p); got != want {
			t.Errorf("%s: uid %d, want %d", p, got, want)
		}
	}
	if err := chownTree(filepath.Join(base, "missing"), m.toAttemptUser); err != nil {
		t.Fatalf("a missing tree: %v", err)
	}
	log := filepath.Join(base, "att.stdout.log")
	write(log, 0)
	if err := chownTree(log, m.toAttemptUser); err != nil {
		t.Fatalf("a file: %v", err)
	}
	if got := owner(log); got != 101000 {
		t.Fatalf("the log: uid %d", got)
	}
	if err := chownTree(filepath.Join(root, "a", "b"), toAttemptUserHere); err != nil {
		t.Fatal(err)
	}
	if got := owner(filepath.Join(root, "a", "b", "mine")); got != containerUID {
		t.Fatalf("handed here: uid %d", got)
	}
}

func TestADirectoryThatKeepsNoOwnerIsFoundWithOneChange(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("needs root to change owners")
	}
	dir := t.TempDir()
	if kept, why := ownerKept(dir); !kept {
		t.Fatalf("a local directory said to keep no owner: %s", why)
	}
	st, err := os.Stat(dir)
	if err != nil || st.Sys().(*syscall.Stat_t).Uid != containerUID {
		t.Fatalf("not handed over: %v", err)
	}
}

func TestOnlyAnOwnerGivenButNotKeptIsTakenAsADirectoryKeepingNone(t *testing.T) {
	dir := t.TempDir()
	failed := errors.New("operation not permitted")
	for _, c := range []struct {
		name  string
		give  error
		stat  error
		owner uint32
		kept  bool
	}{
		{"the owner not given", failed, nil, 0, true},
		{"the owner not read back", nil, failed, 0, true},
		{"the owner given and kept", nil, nil, containerUID, true},
		{"the owner given and not kept", nil, nil, 0, false},
	} {
		kept, why := ownerKeptBy(dir, func(string) error { return c.give }, func(string) (uint32, uint32, error) { return c.owner, c.owner, c.stat })
		if kept != c.kept || !kept && !strings.Contains(why, "still 0:0") {
			t.Errorf("%s: kept %v (%s), want %v", c.name, kept, why, c.kept)
		}
	}
}
