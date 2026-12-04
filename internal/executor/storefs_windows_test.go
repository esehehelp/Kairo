package executor

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"
)

func mklinkJunction(t *testing.T, link, target string) {
	t.Helper()
	if out, err := exec.Command("cmd", "/c", "mklink", "/J", link, target).CombinedOutput(); err != nil {
		t.Fatalf("mklink /J %s %s: %v: %s", link, target, err, out)
	}
	fi, err := os.Lstat(link)
	if err != nil {
		t.Fatal(err)
	}
	if !isLink(fi) {
		t.Fatalf("junction %s not seen as a link (mode %v)", link, fi.Mode())
	}
}

func TestRemoveScratchNeverFollowsAJunction(t *testing.T) {
	ctx := context.Background()
	fs := localStoreFS{}
	outside, files := outsideTree(t)
	root := t.TempDir()
	dir := makeTestScratch(t, root, "att_1", 10)
	mklinkJunction(t, filepath.Join(dir, "junction"), outside)
	if err := os.MkdirAll(filepath.Join(dir, "a", "b"), 0o755); err != nil {
		t.Fatal(err)
	}
	mklinkJunction(t, filepath.Join(dir, "a", "b", "junction"), outside)
	if size, err := fs.Size(ctx, dir); err != nil || size != 10+int64(len("att_1\n")) {
		t.Fatalf("size through junctions: %d %v", size, err)
	}
	if sizes, err := fs.Scan(ctx, root); err != nil || sizes["att_1"] != 10+int64(len("att_1\n")) {
		t.Fatalf("scan through junctions: %v %v", sizes, err)
	}
	if err := fs.Remove(ctx, root, dir, "att_1", false); err != nil || exists(dir) {
		t.Fatalf("remove: %v", err)
	}
	checkKept(t, files)

	if err := os.WriteFile(filepath.Join(outside, scratchMarkerName), []byte("att_2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, scratchDirName, "att_2")
	mklinkJunction(t, link, outside)
	if err := fs.Remove(ctx, root, link, "att_2", false); !errors.Is(err, errScratchLink) || !exists(link) {
		t.Fatalf("a junction as scratch: %v", err)
	}
	if err := fs.Remove(ctx, root, link, "att_2", true); !errors.Is(err, errScratchLink) {
		t.Fatalf("a junction as scratch, only if empty: %v", err)
	}
	if sizes, err := fs.Scan(ctx, root); err != nil || len(sizes) != 0 {
		t.Fatalf("a junction scanned as scratch: %v %v", sizes, err)
	}
	checkKept(t, files)

	elsewhere := t.TempDir()
	makeTestScratch(t, elsewhere, "att_3", 10)
	linked := t.TempDir()
	mklinkJunction(t, filepath.Join(linked, scratchDirName), filepath.Join(elsewhere, scratchDirName))
	if err := fs.Remove(ctx, linked, filepath.Join(linked, scratchDirName, "att_3"), "att_3", false); !errors.Is(err, errScratchLink) || !exists(filepath.Join(elsewhere, scratchDirName, "att_3", "data")) {
		t.Fatalf("a junction as scratch parent: %v", err)
	}
	if _, err := fs.Create(ctx, linked, "att_4"); !errors.Is(err, errScratchLink) {
		t.Fatalf("made under a junction: %v", err)
	}
	if _, err := fs.Scan(ctx, linked); !errors.Is(err, errScratchLink) {
		t.Fatalf("scanned through a junction: %v", err)
	}
}

func TestOpenTreeEntryRefusesReservedNameJunction(t *testing.T) {
	dir := t.TempDir()
	outside, _ := outsideTree(t)
	mklinkJunction(t, filepath.Join(dir, "junction"), outside)
	if err := os.Rename(filepath.Join(dir, "junction"), `\\?\`+filepath.Join(dir, "aux")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for _, name := range []string{"aux", `aux\child`} {
		f, err := openTreeEntry(root, name, os.O_RDONLY)
		if f != nil {
			f.Close()
		}
		if !errors.Is(err, errScratchLink) {
			t.Fatalf("open %s: %v, want a link refusal", name, err)
		}
	}
}

func TestFilesystemTypeTakesNTFSAndExFAT(t *testing.T) {
	if err := checkFilesystemType(os.Getenv("SystemDrive") + `\`); err != nil {
		t.Fatalf("the system drive: %v", err)
	}
	for drive := 'D'; drive <= 'Z'; drive++ {
		root := string(drive) + `:\`
		if _, err := os.Stat(root); err != nil {
			continue
		}
		path, err := windows.UTF16PtrFromString(root)
		if err != nil {
			t.Fatal(err)
		}
		fsName := make([]uint16, windows.MAX_PATH+1)
		if windows.GetVolumeInformation(path, nil, 0, nil, nil, nil, &fsName[0], uint32(len(fsName))) != nil || windows.UTF16ToString(fsName) != "exFAT" {
			continue
		}
		if err := checkFilesystemType(root); err != nil {
			t.Fatalf("exFAT drive %s: %v", root, err)
		}
		return
	}
	t.Log("no exFAT drive here: only NTFS checked")
}
