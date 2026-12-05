package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestACacheOfAnAttemptTakenOverIsNotEvicted(t *testing.T) {
	ctx := context.Background()
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeHealth{}, &logs)
	root := t.TempDir()
	s := servedStore{decl: machine.Store{ID: "v", Class: machine.StoreVolatile, Root: root}, fs: localStoreFS{}, usable: true}
	e.storeWork().stores = []servedStore{s}
	for _, project := range []string{"prj_a", "prj_b"} {
		if _, err := s.fs.CreateKind(ctx, root, kindCache, project); err != nil {
			t.Fatal(err)
		}
	}
	named, none := "prj_a", ""
	e.mu.Lock()
	for _, r := range []AttemptRecord{{AttemptID: "att_named", Cache: &named}, {AttemptID: "att_none", Cache: &none}, {AttemptID: "att_old"}} {
		e.adoptCacheUseLocked(r)
	}
	e.mu.Unlock()
	evict := func(project string) error {
		return e.storeWork().evictCache(ctx, s, store.EvictionOrder{ObjectID: project})
	}
	if err := evict("prj_a"); !errors.Is(err, errEvictInUse) || !strings.Contains(err.Error(), "uses it") {
		t.Fatalf("the cache of an attempt taken over evicted: %v", err)
	}
	if err := evict("prj_b"); !errors.Is(err, errEvictInUse) || !strings.Contains(err.Error(), "att_old") || !strings.Contains(logs.String(), "cache eviction held") {
		t.Fatalf("a cache evicted while an attempt from an older record runs: %v\n%s", err, logs.String())
	}
	e.mu.Lock()
	e.endCacheUseLocked("att_old")
	e.mu.Unlock()
	if err := evict("prj_b"); err != nil || exists(filepath.Join(root, kindCache.dir, "prj_b")) {
		t.Fatalf("not evicted once the older attempt ended: %v", err)
	}
	if err := evict("prj_a"); !errors.Is(err, errEvictInUse) {
		t.Fatalf("still in use: %v", err)
	}
}

func TestAnAttemptRecordSaysWhetherItNamesItsCache(t *testing.T) {
	none := ""
	body, err := json.Marshal(AttemptRecord{AttemptID: "att_1", Cache: &none})
	if err != nil {
		t.Fatal(err)
	}
	var back, old AttemptRecord
	if err := json.Unmarshal(body, &back); err != nil || back.Cache == nil || *back.Cache != "" {
		t.Fatalf("no cache, written %s, read %+v %v", body, back, err)
	}
	if err := json.Unmarshal([]byte(`{"attempt_id":"att_2","pid":1}`), &old); err != nil || old.Cache != nil {
		t.Fatalf("an older record read %+v %v", old, err)
	}
}
