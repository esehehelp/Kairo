package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func runWithFiles(t *testing.T, root, runID string, files map[string]int) string {
	t.Helper()
	dir, err := localStoreFS{}.CreateKind(context.Background(), root, kindOutput, runID)
	if err != nil {
		t.Fatal(err)
	}
	for name, size := range files {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, bytes.Repeat([]byte("x"), size), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestADroppedCheckpointIsRemovedFromItsRunsOutputOnly(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	dir := runWithFiles(t, root, "exe_1", map[string]int{"ckpt/step_1/model.bin": 100, "ckpt/step_1/optim.bin": 20, "ckpt/step_2.pt": 50, "log.txt": 5})
	if n, err := removeRunFile(ctx, root, "exe_1", "ckpt/step_1"); err != nil || n != 120 {
		t.Fatalf("removed %d bytes: %v", n, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "ckpt", "step_1")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("still there: %v", err)
	}
	for _, kept := range []string{"ckpt/step_2.pt", "log.txt", outputMarkerName} {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(kept))); err != nil {
			t.Fatalf("%s removed with it: %v", kept, err)
		}
	}
	if n, err := removeRunFile(ctx, root, "exe_1", "ckpt/step_1"); err != nil || n != 0 {
		t.Fatalf("removed again: %d %v", n, err)
	}
	if n, err := removeRunFile(ctx, root, "exe_1", "ckpt/step_2.pt"); err != nil || n != 50 {
		t.Fatalf("a file: %d %v", n, err)
	}
	if n, err := removeRunFile(ctx, root, "exe_none", "ckpt/step_2.pt"); err != nil || n != 0 {
		t.Fatalf("a run not here: %d %v", n, err)
	}
	for _, bad := range []string{"", "../exe_2/log.txt", "/log.txt", "ckpt//step_2.pt", "ckpt/./step_2.pt", "ckpt/../log.txt", `ckpt\step_2.pt`, outputMarkerName} {
		if _, err := removeRunFile(ctx, root, "exe_1", bad); !errors.Is(err, errOutsideRoot) {
			t.Errorf("%q: %v", bad, err)
		}
	}
	if _, err := removeRunFile(ctx, root, "../exe_1", "log.txt"); !errors.Is(err, errOutsideRoot) {
		t.Fatalf("a run id that is a path: %v", err)
	}
	other := runWithFiles(t, root, "exe_2", map[string]int{"log.txt": 5})
	if err := os.WriteFile(filepath.Join(filepath.Dir(other), outerMarkerName(kindOutput, "exe_2")), []byte("exe_3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := removeRunFile(ctx, root, "exe_2", "log.txt"); !errors.Is(err, errScratchMarker) {
		t.Fatalf("a directory naming another run: %v", err)
	}
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "keep.bin"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "linked")); err != nil {
		t.Logf("no symbolic link made here: %v", err)
		return
	}
	if _, err := removeRunFile(ctx, root, "exe_1", "linked/keep.bin"); !errors.Is(err, errScratchLink) {
		t.Fatalf("removed through a link: %v", err)
	}
	if _, err := removeRunFile(ctx, root, "exe_1", "linked"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(outside, "keep.bin")); err != nil {
		t.Fatalf("a link's target removed: %v", err)
	}
}

type fakeRemovals struct {
	Coordinator
	mu       sync.Mutex
	orders   []store.CheckpointRemoval
	settled  []store.RemovalSettled
	refuseAt string
}

func (f *fakeRemovals) CheckpointRemovalsToMake(context.Context, string) ([]store.CheckpointRemoval, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]store.CheckpointRemoval(nil), f.orders...), nil
}

func (f *fakeRemovals) SettleCheckpointRemoval(_ context.Context, settled store.RemovalSettled) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.settled = append(f.settled, settled)
	if settled.CommandID == f.refuseAt && settled.State == store.RemovalRemoving {
		return store.ErrRemovalRefused
	}
	return nil
}

func TestADroppedCheckpointIsClaimedThenRemovedAndTold(t *testing.T) {
	root := t.TempDir()
	dir := runWithFiles(t, root, "exe_1", map[string]int{"ckpt/step_1.pt": 100, "ckpt/step_2.pt": 50, "ckpt/step_3.pt": 7})
	fake := &fakeRemovals{refuseAt: "cmd_3", orders: []store.CheckpointRemoval{
		{CommandID: "cmd_1", RunID: "exe_1", StoreID: "c-scratch", Root: root, File: "ckpt/step_1.pt"},
		{CommandID: "cmd_2", RunID: "exe_1", StoreID: "c-scratch", Root: root, File: "../escape"},
		{CommandID: "cmd_3", RunID: "exe_1", StoreID: "c-scratch", Root: root, File: "ckpt/step_3.pt"},
		{CommandID: "cmd_4", RunID: "exe_1", StoreID: "other", Root: root, File: "ckpt/step_2.pt"},
	}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}}
	e.storeWork().removeCheckpoints(context.Background())
	want := []store.RemovalSettled{
		{CommandID: "cmd_1", State: store.RemovalRemoving},
		{CommandID: "cmd_1", State: store.RemovalRemoved, Bytes: 100},
		{CommandID: "cmd_2", State: store.RemovalRemoving},
		{CommandID: "cmd_2", State: store.RemovalKept},
		{CommandID: "cmd_3", State: store.RemovalRemoving},
	}
	if len(fake.settled) != len(want) {
		t.Fatalf("settled %+v\n%s", fake.settled, logs.String())
	}
	for i, w := range want {
		got := fake.settled[i]
		if got.CommandID != w.CommandID || got.State != w.State || got.Bytes != w.Bytes || got.RunID != "exe_1" || got.StoreID != "c-scratch" || got.ExecutorID != e.ID {
			t.Fatalf("settled %d: %+v, want %+v", i, got, w)
		}
	}
	if fake.settled[3].Reason == "" {
		t.Fatal("kept without a reason")
	}
	for name, gone := range map[string]bool{"ckpt/step_1.pt": true, "ckpt/step_2.pt": false, "ckpt/step_3.pt": false} {
		_, err := os.Stat(filepath.Join(dir, filepath.FromSlash(name)))
		if gone != errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}
