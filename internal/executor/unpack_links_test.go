package executor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func packedWithLinks(t *testing.T, links map[string]string) (*os.Root, string, string) {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	fs := localStoreFS{}
	dir, err := fs.CreateKind(ctx, root, kindScratch, "att_1")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "step_1000"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "step_1000", "model.bin"), []byte("weights"), 0o644); err != nil {
		t.Fatal(err)
	}
	for name, target := range links {
		if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
			t.Skipf("symbolic links cannot be made here: %v", err)
		}
	}
	res, err := fs.Pack(ctx, root, kindScratch, "att_1", "obj_1")
	if err != nil {
		t.Fatal(err)
	}
	packs, err := os.OpenRoot(filepath.Dir(res.packPath))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { packs.Close() })
	return packs, filepath.Base(res.packPath), filepath.Base(res.manifestPath)
}

func TestALandedOutputKeepsItsLinksWithinIt(t *testing.T) {
	packs, pack, list := packedWithLinks(t, map[string]string{"latest": "step_1000", "weights": "step_1000/model.bin"})
	dest := t.TempDir()
	into, err := os.OpenRoot(dest)
	if err != nil {
		t.Fatal(err)
	}
	defer into.Close()
	var skipped []string
	if _, err := unpackChecked(context.Background(), packs, pack, list, into, false, true, &skipped); err != nil || len(skipped) != 0 {
		t.Fatalf("unpack: %v, skipped %v", err, skipped)
	}
	if target, err := os.Readlink(filepath.Join(dest, "latest")); err != nil || target != "step_1000" {
		t.Fatalf("latest -> %q %v", target, err)
	}
	if body, err := os.ReadFile(filepath.Join(dest, "latest", "model.bin")); err != nil || string(body) != "weights" {
		t.Fatalf("latest/model.bin: %q %v", body, err)
	}
	if body, err := os.ReadFile(filepath.Join(dest, "weights")); err != nil || string(body) != "weights" {
		t.Fatalf("weights: %q %v", body, err)
	}
}

func TestALandedOutputWithALinkOutOfItIsRefused(t *testing.T) {
	for _, target := range []string{"../elsewhere", "step_1000/../../elsewhere", "/etc/passwd"} {
		packs, pack, list := packedWithLinks(t, map[string]string{"out": target})
		into, err := os.OpenRoot(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		var skipped []string
		if _, err := unpackChecked(context.Background(), packs, pack, list, into, false, true, &skipped); !errors.Is(err, errLinkNotMade) {
			t.Fatalf("%s: %v", target, err)
		}
		into.Close()
	}
}

func TestAnInputLeavesItsLinksOut(t *testing.T) {
	packs, pack, list := packedWithLinks(t, map[string]string{"latest": "step_1000"})
	dest := t.TempDir()
	into, err := os.OpenRoot(dest)
	if err != nil {
		t.Fatal(err)
	}
	defer into.Close()
	var skipped []string
	if _, err := unpackChecked(context.Background(), packs, pack, list, into, false, false, &skipped); err != nil || len(skipped) != 1 || skipped[0] != "latest" {
		t.Fatalf("unpack: %v, skipped %v", err, skipped)
	}
	if _, err := os.Lstat(filepath.Join(dest, "latest")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("latest made: %v", err)
	}
}
