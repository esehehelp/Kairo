package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"kairo/internal/machine"
)

type fixedFree struct {
	localStoreFS
	free int64
}

func (f fixedFree) Usage(context.Context, string) (int64, int64, error) { return 1 << 40, f.free, nil }

func TestWritersOnOneFilesystemShareItsRoom(t *testing.T) {
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs).storeWork()
	fs := fixedFree{free: 10 << 30}
	a := servedStore{decl: machine.Store{ID: "a", Class: machine.StoreVolatile, Node: "n", Filesystem: "/srv", Root: t.TempDir()}, fs: fs, usable: true}
	b := servedStore{decl: machine.Store{ID: "b", Class: machine.StoreVolatile, Node: "n", Filesystem: "/srv", Root: t.TempDir()}, fs: fs, usable: true}
	other := servedStore{decl: machine.Store{ID: "c", Class: machine.StoreVolatile, Node: "n", Filesystem: "/data", Root: t.TempDir()}, fs: fs, usable: true}
	ctx := context.Background()
	first, err := e.claimRoom(ctx, a, 6<<30, 0)
	if err != nil {
		t.Fatal(err)
	}
	var short *roomShort
	if _, err := e.claimRoom(ctx, b, 4<<30, 0); !errors.As(err, &short) || short.held != 6<<30 {
		t.Fatalf("a second writer on the same filesystem let past the first's bytes: %v", err)
	}
	third, err := e.claimRoom(ctx, other, 6<<30, 0)
	if err != nil {
		t.Fatalf("a writer on another filesystem refused: %v", err)
	}
	third()
	first()
	first()
	second, err := e.claimRoom(ctx, b, 4<<30, 0)
	if err != nil {
		t.Fatalf("refused once the first was done: %v", err)
	}
	second()
	if held := e.claimed[roomKey(a)]; held != 0 {
		t.Fatalf("%d bytes still held", held)
	}
}

func TestAWriterRefusedForRoomIsTriedAgainSoon(t *testing.T) {
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs).storeWork()
	for i := 0; i < 12; i++ {
		e.roundProblem(&e.fetches, "obj_1", "input not brought here", errors.New("no room"))
	}
	if at := e.fetches.retryAt["obj_1"]; time.Until(at) < 10*time.Minute {
		t.Fatalf("backed off only %s after many failures", time.Until(at))
	}
	e.retryWithin(&e.fetches, "obj_1", roomRetryMost)
	if at := e.fetches.retryAt["obj_1"]; time.Until(at) > roomRetryMost {
		t.Fatalf("a refusal for room waits %s", time.Until(at))
	}
}

func TestARunSnapshotNeedsRoomOnlyForWhatChangedSinceTheLast(t *testing.T) {
	dir := t.TempDir()
	old, recent := filepath.Join(dir, "ckpt", "step_10.pt"), filepath.Join(dir, "log.txt")
	if err := os.MkdirAll(filepath.Dir(old), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(old, make([]byte, 9000), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(recent, make([]byte, 300), 0o644); err != nil {
		t.Fatal(err)
	}
	since := time.Now().Add(-time.Hour)
	if err := os.Chtimes(old, since.Add(-time.Hour), since.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got := bytesSince(dir, since); got != 300 {
		t.Fatalf("bytes since the last snapshot %d, want 300", got)
	}
	if got := bytesSince(dir, time.Time{}); got != 9300 {
		t.Fatalf("bytes of a first snapshot %d, want 9300", got)
	}
}

func TestTheRawCacheAndTheOtherWritersShareTheirStoresRoom(t *testing.T) {
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	root := t.TempDir()
	s := servedStore{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Node: "n", Filesystem: "/srv", Root: root}, fs: fixedFree{free: 10 << 30}, usable: true}
	e.storeWork().stores = []servedStore{s}
	cache, err := e.storeWork().rawCacheFor(s)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.close()
	cache.floor = func() int64 { return 1 << 30 }
	ctx := context.Background()
	pack, err := e.storeWork().claimRoom(ctx, s, 6<<30, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cache.reserve(ctx, 4<<30); ok {
		t.Fatal("a raw file let past a pack's bytes")
	}
	release, ok := cache.reserve(ctx, 2<<30)
	if !ok {
		t.Fatal("a raw file within the room refused")
	}
	var short *roomShort
	if _, err := e.storeWork().claimRoom(ctx, s, 2<<30, 0); !errors.As(err, &short) || short.held != 8<<30 {
		t.Fatalf("a fetch let past the raw file's bytes: %v", err)
	}
	release()
	pack()
	if held := e.storeWork().claimed[roomKey(s)]; held != 0 {
		t.Fatalf("%d bytes still held", held)
	}
}
