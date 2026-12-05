package executor

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestAStoreWhoseDirectoriesKeepNoOwnerIsRememberedForLaterAttempts(t *testing.T) {
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "f", Class: machine.StoreVolatile, Root: t.TempDir()}, fs: localStoreFS{}, usable: true},
		{decl: machine.Store{ID: "g", Class: machine.StoreVolatile, Root: t.TempDir()}, fs: localStoreFS{}, usable: true},
	}
	writable := []string{containerRunDir, containerRoot + "/scratch", containerRoot + "/output", containerRoot + "/cache"}
	launch := func(id, storeID string) *store.Launch {
		l := &store.Launch{Store: storeID}
		l.Attempt.ID = id
		return l
	}
	if got := e.unownedFor(launch("att_1", "f"), writable); len(got) != 0 {
		t.Fatalf("known before any attempt said so: %v", got)
	}
	run := filepath.Join(e.containerDir("att_1"), "run")
	if err := os.MkdirAll(run, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(run, unownedName), []byte(containerRoot+"/cache\n"+containerRoot+"/output\n/etc\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	e.learnUnowned("att_1")
	if !strings.Contains(logs.String(), "do not keep their owner") {
		t.Fatalf("logs:\n%s", logs.String())
	}
	if got := e.unownedFor(launch("att_2", "f"), writable); !slices.Equal(got, []string{containerRoot + "/output", containerRoot + "/cache"}) {
		t.Fatalf("a later attempt on the store told %v", got)
	}
	if got := e.unownedFor(launch("att_3", "g"), writable); len(got) != 0 {
		t.Fatalf("an attempt on another store told %v", got)
	}
	again := storesExecutor(t, &fakeHealth{}, &logs)
	again.storeWork().stores = e.storeWork().stores
	if got := again.unownedFor(launch("att_4", "f"), writable); len(got) != 0 {
		t.Fatalf("a restarted agent did not check again: %v", got)
	}
}
