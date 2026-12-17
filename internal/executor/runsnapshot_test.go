package executor

import (
	"archive/tar"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"io/fs"

	"github.com/klauspost/compress/zstd"

	"kairo/internal/store"
)

func mtimeOnly(t *testing.T) {
	t.Helper()
	was := fileChangedAt
	fileChangedAt = func(_ string, info fs.FileInfo) time.Time { return info.ModTime() }
	t.Cleanup(func() { fileChangedAt = was })
}

func TestARunSnapshotHoldsTheFilesChangedSinceThePreviousOne(t *testing.T) {
	mtimeOnly(t)
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "store")
	fs := localStoreFS{}
	dir, err := fs.CreateKind(ctx, root, kindOutput, "exe_run")
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, body string, at time.Time) {
		t.Helper()
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, at, at); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-3 * time.Hour)
	write("ckpt/step-100.pt", "old weights", old)
	write("metrics.jsonl", "{}\n", old)
	first, err := fs.PackSince(ctx, root, kindOutput, "exe_run", "obj_s1", time.Time{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.files != 2 {
		t.Fatalf("first snapshot %+v", first)
	}
	previous := time.Now().Add(-time.Hour)
	write("ckpt/step-200.pt", "new weights", time.Now())
	second, err := fs.PackSince(ctx, root, kindOutput, "exe_run", "obj_s2", previous, first.present)
	if err != nil {
		t.Fatal(err)
	}
	if second.files != 1 || !strings.Contains(second.listBody, "ckpt/step-200.pt") || strings.Contains(second.listBody, "step-100") {
		t.Fatalf("second snapshot %+v", second)
	}
	for _, name := range []string{"ckpt/step-100.pt", "ckpt/step-200.pt", "metrics.jsonl"} {
		if !exists(filepath.Join(dir, filepath.FromSlash(name))) {
			t.Fatalf("%s left the run's directory", name)
		}
	}
}

func packMember(t *testing.T, packPath, name string) (string, bool) {
	t.Helper()
	f, err := os.Open(packPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := zstd.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	tr := tar.NewReader(zr)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return "", false
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Name == name {
			body, err := io.ReadAll(tr)
			if err != nil {
				t.Fatal(err)
			}
			return string(body), true
		}
	}
}

func TestARunSnapshotListsEverythingTheOutputHeldThen(t *testing.T) {
	mtimeOnly(t)
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "store")
	fs := localStoreFS{}
	dir, err := fs.CreateKind(ctx, root, kindOutput, "exe_run")
	if err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-3 * time.Hour)
	for name, body := range map[string]string{"ckpt/step-100.pt": "old weights", "metrics.jsonl": "{}", presentListName: "the work's own"} {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, old, old); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ckpt", "step-200.pt"), []byte("new weights"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := fs.PackSince(ctx, root, kindOutput, "exe_run", "obj_s2", time.Now().Add(-time.Hour), []string{"f\tckpt/step-100.pt", "f\tmetrics.jsonl"})
	if err != nil {
		t.Fatal(err)
	}
	if !res.presentListed || res.files != 1 || !packMade("e", store.PackOrder{ObjectID: "obj_s2"}, res).PresentListed {
		t.Fatalf("snapshot %+v", res)
	}
	body, ok := packMember(t, res.packPath, presentListName)
	want := presentListHeader + "\nd\tckpt\nf\tckpt/step-100.pt\nf\tckpt/step-200.pt\nd\tempty\nf\tmetrics.jsonl\n"
	if !ok || body != want {
		t.Fatalf("present list %q, want %q", body, want)
	}
	if !strings.Contains(res.listBody, presentListName+"\t") {
		t.Fatalf("the present list not in the manifest:\n%s", res.listBody)
	}
	whole, err := fs.Pack(ctx, root, kindOutput, "exe_run", "obj_whole")
	if err != nil {
		t.Fatal(err)
	}
	if own, _ := packMember(t, whole.packPath, presentListName); own != "the work's own" || whole.presentListed {
		t.Fatalf("an output's own pack carries a present list (%q)", own)
	}
}
