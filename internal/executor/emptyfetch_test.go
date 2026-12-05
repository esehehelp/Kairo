package executor

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestAnEmptyObjectIsBroughtAsAnEmptyDirectory(t *testing.T) {
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs).storeWork()
	root := t.TempDir()
	s := servedStore{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}
	ctx := context.Background()
	made, err := e.fetchOne(ctx, s, store.FetchOrder{ObjectID: "obj_empty", StoreID: "v", Root: root, Empty: true}, nil)
	if err != nil || made.Bytes != 0 || made.Path != filepath.Join(root, inputsDirName, "obj_empty") {
		t.Fatalf("fetch %+v %v", made, err)
	}
	if entries, err := os.ReadDir(made.Path); err != nil || len(entries) != 0 {
		t.Fatalf("input directory %v %v", entries, err)
	}
	landed, err := e.landOne(ctx, s, store.FetchOrder{ObjectID: "obj_empty", StoreID: "v", Root: root, RunID: "exe_new", Empty: true}, nil)
	if err != nil || landed.Path != filepath.Join(root, outputDirName, "exe_new") {
		t.Fatalf("landing %+v %v", landed, err)
	}
	body, err := os.ReadFile(filepath.Join(landed.Path, outputMarkerName))
	if err != nil || strings.TrimSpace(string(body)) != "exe_new" {
		t.Fatalf("the landed output's marker %q %v", body, err)
	}
	if again, err := e.landOne(ctx, s, store.FetchOrder{ObjectID: "obj_empty", StoreID: "v", Root: root, RunID: "exe_new", Empty: true}, nil); err != nil || again.Path != landed.Path {
		t.Fatalf("landed again %+v %v", again, err)
	}
}
