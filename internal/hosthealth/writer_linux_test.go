package hosthealth

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestTheReportIsRootsAloneUnlessAGroupIsGivenToRead(t *testing.T) {
	dir := t.TempDir()
	run := func(context.Context, string, ...string) ([]byte, error) { return []byte(`{"report":[]}`), nil }
	alone := &Writer{Path: filepath.Join(dir, "alone.json"), LVSEvery: time.Minute, Run: run}
	if err := alone.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(alone.Path); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("no group given: %v %v", st.Mode(), err)
	}
	gid := os.Getgid()
	shared := &Writer{Path: filepath.Join(dir, "shared.json"), LVSEvery: time.Minute, Run: run, Owner: func() (int, bool) { return gid, true }}
	if err := shared.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(shared.Path)
	if err != nil || st.Mode().Perm() != 0o640 || int(st.Sys().(*syscall.Stat_t).Gid) != gid {
		t.Fatalf("group %d given: %v %v", gid, st, err)
	}
}
