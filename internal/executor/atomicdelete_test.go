package executor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestADirectoryIsDeletedAsideSoAnInterruptedDeleteLeavesNoHalfOfIt(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	var fs localStoreFS
	dir, err := fs.CreateKind(ctx, root, kindOutput, "exe_1")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "ckpt"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ckpt", "step_1.pt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	left := filepath.Join(root, outputDirName, "exe_1"+deletingSuffix)
	if err := os.MkdirAll(filepath.Join(left, "half"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(left, "half", "rest.bin"), []byte("y"), 0o644); err != nil {
		t.Fatal(err)
	}
	if ids, _, err := fs.ListKind(ctx, root, kindOutput); err != nil || len(ids) != 1 || ids[0] != "exe_1" {
		t.Fatalf("listed %v %v (a directory set aside listed as an output)", ids, err)
	}
	if err := fs.RemoveKind(ctx, root, kindOutput, dir, "exe_1", false); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{dir, left} {
		if _, err := os.Lstat(p); !os.IsNotExist(err) {
			t.Fatalf("%s left: %v", p, err)
		}
	}

	inputs := filepath.Join(root, inputsDirName)
	if err := os.MkdirAll(filepath.Join(inputs, "obj_1", "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(inputs, "obj_2"+deletingSuffix, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := removeBrought(root, "obj_1"); err != nil {
		t.Fatal(err)
	}
	if err := removeBrought(root, "obj_2"); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(inputs); err != nil || len(entries) != 0 {
		t.Fatalf("inputs left %v %v", entries, err)
	}
}
