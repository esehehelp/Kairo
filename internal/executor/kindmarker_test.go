package executor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTheWorkRemovingItsOwnMarkerChangesNothing(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var fs localStoreFS
	for _, kind := range []dirKind{kindOutput, kindScratch, kindCache} {
		dir, err := fs.CreateKind(ctx, root, kind, "exe_1")
		if err != nil {
			t.Fatal(err)
		}
		outer := filepath.Join(root, kind.dir, outerMarkerName(kind, "exe_1"))
		for _, p := range []string{filepath.Join(dir, kind.marker), outer} {
			if body, err := os.ReadFile(p); err != nil || strings.TrimSpace(string(body)) != "exe_1" {
				t.Fatalf("%s: marker %s %q %v", kind.dir, p, body, err)
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "data"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(dir, kind.marker)); err != nil {
			t.Fatal(err)
		}
		if ids, _, err := fs.ListKind(ctx, root, kind); err != nil || len(ids) != 1 || ids[0] != "exe_1" {
			t.Fatalf("%s: listed %v %v", kind.dir, ids, err)
		}
		if err := fs.RemoveKind(ctx, root, kind, dir, "exe_1", false); err != nil || exists(dir) || exists(outer) {
			t.Fatalf("%s: removed %v, directory there %v, marker there %v", kind.dir, err, exists(dir), exists(outer))
		}
	}
}

func TestADirectoryOfTheOldKindIsTakenOverOnFirstSight(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var fs localStoreFS
	for id, names := range map[string]string{"exe_old": "exe_old", "exe_odd": "exe_other"} {
		dir := filepath.Join(root, outputDirName, id)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, outputMarkerName), []byte(names+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	ids, _, err := fs.ListKind(ctx, root, kindOutput)
	if err != nil || len(ids) != 1 || ids[0] != "exe_old" {
		t.Fatalf("listed %v %v", ids, err)
	}
	if body, err := os.ReadFile(filepath.Join(root, outputDirName, outerMarkerName(kindOutput, "exe_old"))); err != nil || strings.TrimSpace(string(body)) != "exe_old" {
		t.Fatalf("not taken over: %q %v", body, err)
	}
	if exists(filepath.Join(root, outputDirName, outerMarkerName(kindOutput, "exe_odd"))) {
		t.Fatal("a directory whose marker names another was taken over")
	}
	if err := os.Remove(filepath.Join(root, outputDirName, "exe_old", outputMarkerName)); err != nil {
		t.Fatal(err)
	}
	if dir, err := fs.CreateKind(ctx, root, kindOutput, "exe_old"); err != nil || dir != filepath.Join(root, outputDirName, "exe_old") {
		t.Fatalf("found again by its outer marker: %q %v", dir, err)
	}
}

func TestAnOuterMarkerThatIsALinkOrADirectoryIsRefused(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var fs localStoreFS
	dir, err := fs.CreateKind(ctx, root, kindScratch, "att_1")
	if err != nil {
		t.Fatal(err)
	}
	outer := filepath.Join(root, scratchDirName, outerMarkerName(kindScratch, "att_1"))
	if err := os.Remove(outer); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(outer, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fs.RemoveKind(ctx, root, kindScratch, dir, "att_1", false); !errors.Is(err, errScratchMarker) || !exists(dir) {
		t.Fatalf("a marker that is a directory: %v", err)
	}
	if _, err := fs.CreateKind(ctx, root, kindScratch, "att_2"); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(outer); err != nil {
		t.Fatal(err)
	}
	symlinkOrSkip(t, filepath.Join(root, scratchDirName, outerMarkerName(kindScratch, "att_2")), outer)
	if err := fs.RemoveKind(ctx, root, kindScratch, dir, "att_1", false); !errors.Is(err, errScratchMarker) || !exists(dir) {
		t.Fatalf("a marker that is a link: %v", err)
	}
}

func TestAnOuterMarkerIsNeverThereWithoutItsDirectoryWhileOneIsMade(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var fs localStoreFS
	if _, err := fs.CreateKind(ctx, root, kindOutput, "exe_first"); err != nil {
		t.Fatal(err)
	}
	kinds := filepath.Join(root, outputDirName)
	done := make(chan struct{})
	var wg sync.WaitGroup
	var seen []string
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			entries, _ := os.ReadDir(kinds)
			for _, e := range entries {
				if id, ok := outerMarkerID(kindOutput, e.Name()); ok {
					if _, err := os.Lstat(filepath.Join(kinds, id)); err != nil {
						seen = append(seen, id)
					}
				}
			}
			if _, _, err := fs.ListKind(ctx, root, kindOutput); err != nil {
				seen = append(seen, err.Error())
			}
		}
	}()
	for i := 0; i < 200; i++ {
		if _, err := fs.CreateKind(ctx, root, kindOutput, fmt.Sprintf("exe_%d", i)); err != nil {
			t.Error(err)
		}
	}
	close(done)
	wg.Wait()
	if len(seen) != 0 {
		t.Fatalf("outer markers seen without their directory: %v", seen)
	}
	for i := 0; i < 200; i++ {
		if !exists(filepath.Join(kinds, outerMarkerName(kindOutput, fmt.Sprintf("exe_%d", i)))) {
			t.Fatalf("exe_%d's outer marker removed while it was made", i)
		}
	}
	if err := os.Mkdir(filepath.Join(kinds, outerMarkerName(kindOutput, "exe_blocked")), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.CreateKind(ctx, root, kindOutput, "exe_blocked"); err == nil || exists(filepath.Join(kinds, "exe_blocked")) {
		t.Fatalf("made though its outer marker could not be written: %v", err)
	}
}

func TestAnOrphanOuterMarkerIsRemovedOnlyOnceItIsOld(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var fs localStoreFS
	kinds := filepath.Join(root, scratchDirName)
	if err := os.MkdirAll(filepath.Join(kinds, "att_going"+deletingSuffix), 0o755); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * orphanMarkerAge)
	for name, age := range map[string]time.Duration{outerMarkerName(kindScratch, "att_tmp") + markerTempInfix + "aa": 2 * orphanMarkerAge, outerMarkerName(kindScratch, "att_tmp") + markerTempInfix + "bb": 0} {
		p := filepath.Join(kinds, name)
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		at := time.Now().Add(-age)
		if err := os.Chtimes(p, at, at); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		if exists(filepath.Join(kinds, outerMarkerName(kindScratch, "att_tmp")+markerTempInfix+"aa")) || !exists(filepath.Join(kinds, outerMarkerName(kindScratch, "att_tmp")+markerTempInfix+"bb")) {
			t.Error("an old marker being written not removed, or a fresh one removed")
		}
	}()
	for _, id := range []string{"att_fresh", "att_old", "att_going"} {
		p := filepath.Join(kinds, outerMarkerName(kindScratch, id))
		if err := os.WriteFile(p, []byte(id+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if id != "att_fresh" {
			if err := os.Chtimes(p, old, old); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, _, err := fs.ListKind(ctx, root, kindScratch); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]bool{"att_fresh": true, "att_old": false, "att_going": true} {
		if got := exists(filepath.Join(kinds, outerMarkerName(kindScratch, id))); got != want {
			t.Errorf("%s's orphan marker kept %v, want %v", id, got, want)
		}
	}
}

func TestARemovalCutShortIsFinishedWithItsMarker(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var fs localStoreFS
	dir, err := fs.CreateKind(ctx, root, kindOutput, "exe_cut")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "left"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir, dir+deletingSuffix); err != nil {
		t.Fatal(err)
	}
	outer := filepath.Join(root, outputDirName, outerMarkerName(kindOutput, "exe_cut"))
	if err := fs.RemoveKind(ctx, root, kindOutput, dir, "exe_cut", false); err != nil || exists(dir+deletingSuffix) || exists(outer) {
		t.Fatalf("finished %v, aside there %v, marker there %v", err, exists(dir+deletingSuffix), exists(outer))
	}
}
