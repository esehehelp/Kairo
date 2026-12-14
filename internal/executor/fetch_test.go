package executor

import (
	"bytes"
	"context"
	"math"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
)

type fakeFetches struct {
	Coordinator
	fmu     sync.Mutex
	orders  []store.FetchOrder
	made    []store.FetchMade
	refused []store.FetchRefused
	gone    bool
}

func (f *fakeFetches) RefuseFetch(_ context.Context, refused store.FetchRefused) error {
	f.fmu.Lock()
	defer f.fmu.Unlock()
	f.refused = append(f.refused, refused)
	return nil
}

func (f *fakeFetches) FetchesToMake(context.Context, string) ([]store.FetchOrder, error) {
	f.fmu.Lock()
	defer f.fmu.Unlock()
	return append([]store.FetchOrder(nil), f.orders...), nil
}

func (f *fakeFetches) RecordFetch(_ context.Context, made store.FetchMade) error {
	f.fmu.Lock()
	defer f.fmu.Unlock()
	f.made = append(f.made, made)
	if f.gone {
		return store.ErrNotFound
	}
	return nil
}

func TestAnObjectIsBroughtFromItsDurableCopy(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	volatile, durable, data := filepath.Join(base, "volatile"), filepath.Join(base, "durable"), filepath.Join(base, "data")
	for _, d := range []string{volatile, durable} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	importedTree(t, data)
	old := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	if err := os.Chtimes(filepath.Join(data, "meta.json"), old, old); err != nil {
		t.Fatal(err)
	}
	res, err := (localStoreFS{}).PackDir(ctx, volatile, data, "obj_d")
	if err != nil {
		t.Fatal(err)
	}
	month := filepath.Join(durable, objectsDirName, "202611")
	if err := os.MkdirAll(month, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{res.packPath, res.manifestPath} {
		body, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(month, filepath.Base(p)), body, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
	}
	fake := &fakeFetches{}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: volatile}, fs: localStoreFS{}, usable: true},
		{decl: machine.Store{ID: "e-durable", Class: machine.StoreDurable, Root: durable}, fs: localStoreFS{}, usable: true},
	}
	order := store.FetchOrder{ObjectID: "obj_d", StoreID: "c-scratch", Root: volatile, PackBytes: res.packBytes, ContentBytes: res.contentBytes,
		PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash, Source: store.CopySource{Local: true, StoreID: "e-durable", Root: durable, Month: "202611"}}
	bad := order
	bad.ObjectID, bad.PackSHA256 = "obj_bad", strings.Repeat("0", 64)
	for _, name := range []string{"obj_bad" + packSuffix, "obj_bad" + packSuffix + manifestSuffix} {
		src := filepath.Join(month, strings.Replace(name, "obj_bad", "obj_d", 1))
		body, _ := os.ReadFile(src)
		if err := os.WriteFile(filepath.Join(month, name), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fake.orders = []store.FetchOrder{order, bad}
	e.storeWork().fetchDue(ctx)
	if len(fake.made) != 1 || fake.made[0].ObjectID != "obj_d" || fake.made[0].Bytes != res.contentBytes || fake.made[0].Path != filepath.Join(volatile, inputsDirName, "obj_d") {
		t.Fatalf("made %+v\n%s", fake.made, logs.String())
	}
	got := filepath.Join(volatile, inputsDirName, "obj_d")
	body, err := os.ReadFile(filepath.Join(got, "meta.json"))
	if err != nil || string(body) != `{"rows": 3}` {
		t.Fatalf("meta.json: %q %v", body, err)
	}
	if fi, err := os.Stat(filepath.Join(got, "meta.json")); err != nil || !fi.ModTime().Equal(old) {
		t.Fatalf("mtime %v %v, want %v", fi.ModTime(), err, old)
	}
	if fi, err := os.Stat(filepath.Join(got, "shards", "0.bin")); err != nil || fi.Size() != 4096 {
		t.Fatalf("shards/0.bin: %v", err)
	}
	for _, p := range []string{got + partialSuffix, filepath.Join(volatile, inputsDirName, "obj_d"+packSuffix+partialSuffix), filepath.Join(volatile, inputsDirName, "obj_bad")} {
		if exists(p) {
			t.Fatalf("%s left", p)
		}
	}
	if !strings.Contains(logs.String(), "obj_bad") {
		t.Fatalf("the bad copy was not warned of:\n%s", logs.String())
	}
	e.storeWork().stores[0].decl.ReserveFreeBytes = math.MaxInt64
	fake.orders, fake.made = []store.FetchOrder{order}, nil
	e.storeWork().fetches = round{}
	e.storeWork().fetchDue(ctx)
	if len(fake.made) != 1 || fake.made[0].Bytes != res.contentBytes {
		t.Fatalf("again: %+v", fake.made)
	}
}

func TestAFetchRefusedForRoomIsToldToTheDaemon(t *testing.T) {
	volatile := t.TempDir()
	fake := &fakeFetches{}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: volatile, ReserveFreeBytes: math.MaxInt64}, fs: localStoreFS{}, usable: true},
	}
	fake.orders = []store.FetchOrder{{ObjectID: "obj_d", StoreID: "c-scratch", Root: volatile, PackBytes: 100, ContentBytes: 900}}
	e.storeWork().fetchDue(context.Background())
	if len(fake.made) != 0 || len(fake.refused) != 1 {
		t.Fatalf("made %+v, refused %+v\n%s", fake.made, fake.refused, logs.String())
	}
	r := fake.refused[0]
	if r.ObjectID != "obj_d" || r.StoreID != "c-scratch" || r.ExecutorID != e.ID || r.NeedBytes != 900 || r.LeaveBytes != math.MaxInt64 || r.FreeBytes <= 0 {
		t.Fatalf("refused %+v", r)
	}
}

func TestAnUnpackLeftByAnEarlierTryIsRemovedBeforeTheRoomIsWeighed(t *testing.T) {
	volatile := t.TempDir()
	partial := filepath.Join(volatile, inputsDirName, "obj_d"+partialSuffix)
	if err := os.MkdirAll(partial, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(partial, "half.bin"), make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	fake := &fakeFetches{}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{
		{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: volatile, ReserveFreeBytes: math.MaxInt64}, fs: localStoreFS{}, usable: true},
	}
	fake.orders = []store.FetchOrder{{ObjectID: "obj_d", StoreID: "c-scratch", Root: volatile, PackBytes: 100, ContentBytes: 900}}
	e.storeWork().fetchDue(context.Background())
	if len(fake.refused) != 1 {
		t.Fatalf("made %+v, refused %+v\n%s", fake.made, fake.refused, logs.String())
	}
	if exists(partial) {
		t.Fatal("the unpack an earlier try left still took room when this fetch's room was weighed")
	}
}

func TestFetchNeedsRoomOnlyForTheTree(t *testing.T) {
	order := store.FetchOrder{PackBytes: 100, ContentBytes: 900}
	if got := fetchBytesNeeded(order); got != 900 {
		t.Fatalf("needs %d bytes, want 900", got)
	}
	if got := fetchBytesNeeded(store.FetchOrder{PackBytes: 100}); got != 100 {
		t.Fatalf("with no content size: needs %d bytes, want the pack's 100", got)
	}
	order.Chain = []store.FetchPart{{PackBytes: 10, ContentBytes: 30}, {PackBytes: 20, ContentBytes: 50}}
	if got := chainBytesNeeded(order); got != 80 {
		t.Fatalf("the chain needs %d bytes, want 80", got)
	}
}

func TestAnObjectIsBroughtFromAnotherNodesDurableCopy(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	volatile, durable, data := filepath.Join(base, "volatile"), filepath.Join(base, "durable"), filepath.Join(base, "data")
	for _, d := range []string{volatile, durable} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	importedTree(t, data)
	res, err := (localStoreFS{}).PackDir(ctx, volatile, data, "obj_1")
	if err != nil {
		t.Fatal(err)
	}
	month := filepath.Join(durable, objectsDirName, "202611")
	if err := os.MkdirAll(month, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{res.packPath, res.manifestPath} {
		if err := os.Rename(p, filepath.Join(month, filepath.Base(p))); err != nil {
			t.Fatal(err)
		}
	}
	copies := newFakeCopies()
	copies.token, copies.readFor = "kairo_fetch_secret", store.PackRead{StoreID: "e-durable", Root: durable, Month: "202611"}
	var serverLogs, logs bytes.Buffer
	holder := storesExecutor(t, copies, &serverLogs)
	holder.storeWork().stores = []servedStore{{decl: machine.Store{ID: "e-durable", Class: machine.StoreDurable, Root: durable}, fs: localStoreFS{}, usable: true}}
	server := httptest.NewTLSServer(&PackServer{Store: copies, NodeID: "node", Executors: []*Local{holder}, Logger: holder.Logger})
	defer server.Close()

	fake := &fakeFetches{}
	e := storesExecutor(t, fake, &logs)
	e.PackClient = server.Client()
	e.storeWork().stores = []servedStore{{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: volatile}, fs: localStoreFS{}, usable: true}}
	fake.orders = []store.FetchOrder{{ObjectID: "obj_1", StoreID: "c-scratch", Root: volatile, PackBytes: res.packBytes, ContentBytes: res.contentBytes,
		PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash,
		Source: store.CopySource{StoreID: "e-durable", Root: durable, Month: "202611", Addr: strings.TrimPrefix(server.URL, "https://"), Token: "kairo_fetch_secret"}}}
	e.storeWork().fetchDue(ctx)
	if len(fake.made) != 1 || fake.made[0].Bytes != res.contentBytes {
		t.Fatalf("made %+v\n%s\n%s", fake.made, logs.String(), serverLogs.String())
	}
	if body, err := os.ReadFile(filepath.Join(volatile, inputsDirName, "obj_1", "meta.json")); err != nil || string(body) != `{"rows": 3}` {
		t.Fatalf("meta.json: %q %v", body, err)
	}
}
