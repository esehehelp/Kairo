//go:build !windows

package executor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestAnUnpackedFileKeepsItsExecuteBits(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	fs := localStoreFS{}
	dir, err := fs.CreateKind(ctx, root, kindOutput, "exe_1")
	if err != nil {
		t.Fatal(err)
	}
	for name, mode := range map[string]os.FileMode{"bin/tool": 0o700, "data.txt": 0o644, "run.sh": 0o644} {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("#!/bin/sh\n"), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
	}
	res, err := fs.Pack(ctx, root, kindOutput, "exe_1", "obj_1")
	if err != nil {
		t.Fatal(err)
	}
	packs, err := os.OpenRoot(filepath.Dir(res.packPath))
	if err != nil {
		t.Fatal(err)
	}
	defer packs.Close()
	for _, tc := range []struct {
		execBits bool
		want     map[string]os.FileMode
	}{
		{false, map[string]os.FileMode{"bin/tool": 0o755, "data.txt": 0o644, "run.sh": 0o644}},
		{true, map[string]os.FileMode{"bin/tool": 0o755, "data.txt": 0o755, "run.sh": 0o755}},
	} {
		dest := t.TempDir()
		into, err := os.OpenRoot(dest)
		if err != nil {
			t.Fatal(err)
		}
		var skipped []string
		if _, err := unpackChecked(ctx, packs, filepath.Base(res.packPath), filepath.Base(res.manifestPath), into, tc.execBits, false, &skipped); err != nil {
			t.Fatal(err)
		}
		into.Close()
		for name, want := range tc.want {
			fi, err := os.Stat(filepath.Join(dest, filepath.FromSlash(name)))
			if err != nil {
				t.Fatal(err)
			}
			if got := fi.Mode().Perm(); got != want {
				t.Errorf("execBits %v: %s is %o, want %o", tc.execBits, name, got, want)
			}
		}
	}
}

func TestAWindowsPacksProgramsAreExecutableOnceUnpacked(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	root, data := filepath.Join(base, "volatile"), filepath.Join(base, "data")
	elf, sh := "\x7fELF\x02\x01\x01", "#!/bin/sh\necho hi\n"
	files := map[string]struct {
		body string
		mode os.FileMode
		want os.FileMode
	}{
		"bin/nid-corpus": {elf, 0o666, 0o755},
		"run.sh":         {sh, 0o666, 0o755},
		"data.txt":       {"rows\n", 0o666, 0o644},
		"lib/plugin.so":  {elf, 0o644, 0o644},
		"lib/hook.sh":    {sh, 0o644, 0o644},
	}
	for name, f := range files {
		p := filepath.Join(data, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(f.body), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, f.mode); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	res, err := (localStoreFS{}).PackDir(ctx, root, data, "obj_w")
	if err != nil {
		t.Fatal(err)
	}
	packs, err := os.OpenRoot(filepath.Dir(res.packPath))
	if err != nil {
		t.Fatal(err)
	}
	defer packs.Close()
	dest := t.TempDir()
	into, err := os.OpenRoot(dest)
	if err != nil {
		t.Fatal(err)
	}
	defer into.Close()
	var skipped []string
	if _, err := unpackChecked(ctx, packs, filepath.Base(res.packPath), filepath.Base(res.manifestPath), into, false, false, &skipped); err != nil {
		t.Fatal(err)
	}
	for name, f := range files {
		fi, err := os.Stat(filepath.Join(dest, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		if got := fi.Mode().Perm(); got != f.want {
			t.Errorf("%s packed %o: unpacked %o, want %o", name, f.mode, got, f.want)
		}
	}
}
