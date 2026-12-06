package executor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

type durablePack struct {
	durable, volatile string
	order             store.FetchOrder
	month             string
	res               packResult
}

func packedOnDurable(t *testing.T, id string) durablePack {
	t.Helper()
	base := t.TempDir()
	p := durablePack{durable: filepath.Join(base, "durable"), volatile: filepath.Join(base, "volatile")}
	data := filepath.Join(base, "data")
	for _, d := range []string{p.volatile, p.durable} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	importedTree(t, data)
	res, err := (localStoreFS{}).PackDir(context.Background(), p.volatile, data, id)
	if err != nil {
		t.Fatal(err)
	}
	p.res = res
	p.month = filepath.Join(p.durable, objectsDirName, "202611")
	if err := os.MkdirAll(p.month, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{res.packPath, res.manifestPath} {
		if err := os.Rename(f, filepath.Join(p.month, filepath.Base(f))); err != nil {
			t.Fatal(err)
		}
	}
	p.order = store.FetchOrder{ObjectID: id, StoreID: "c-scratch", Root: p.volatile, PackBytes: res.packBytes, ContentBytes: res.contentBytes,
		PackSHA256: res.packSHA256, ManifestSHA256: res.manifestHash, Source: store.CopySource{Local: true, StoreID: "e-durable", Root: p.durable, Month: "202611"}}
	return p
}

func (p durablePack) durableStore() servedStore {
	return servedStore{decl: machine.Store{ID: "e-durable", Class: machine.StoreDurable, Root: p.durable}, fs: localStoreFS{}, usable: true}
}

func TestAFetchFitsWhereItsTreeFitsThoughNotItsPackToo(t *testing.T) {
	ctx := context.Background()
	p := packedOnDurable(t, "obj_r")
	if p.res.packBytes >= p.res.contentBytes {
		t.Fatalf("the pack (%d bytes) is not smaller than its tree (%d bytes)", p.res.packBytes, p.res.contentBytes)
	}
	const reserve = 1 << 20
	scratch := func(free int64) servedStore {
		return servedStore{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: p.volatile, ReserveFreeBytes: reserve}, fs: fixedFree{free: free}, usable: true}
	}
	fake := &fakeFetches{orders: []store.FetchOrder{p.order}}
	var logs bytes.Buffer
	e := storesExecutor(t, fake, &logs)
	e.storeWork().stores = []servedStore{scratch(reserve + p.res.contentBytes - 1), p.durableStore()}
	e.storeWork().fetchDue(ctx)
	if len(fake.made) != 0 || len(fake.refused) != 1 || fake.refused[0].NeedBytes != p.res.contentBytes {
		t.Fatalf("with less room than its tree: made %+v, refused %+v\n%s", fake.made, fake.refused, logs.String())
	}
	free := reserve + p.res.contentBytes + p.res.packBytes/2
	if free-(p.res.packBytes+p.res.contentBytes) >= reserve {
		t.Fatal("the room left would hold the pack and its tree both")
	}
	e.storeWork().stores[0] = scratch(free)
	e.storeWork().fetches = round{}
	fake.refused = nil
	e.storeWork().fetchDue(ctx)
	if len(fake.made) != 1 || fake.made[0].Bytes != p.res.contentBytes || len(fake.refused) != 0 {
		t.Fatalf("with room for its tree: made %+v, refused %+v\n%s", fake.made, fake.refused, logs.String())
	}
	inputs := filepath.Join(p.volatile, inputsDirName)
	if body, err := os.ReadFile(filepath.Join(inputs, "obj_r", "meta.json")); err != nil || string(body) != `{"rows": 3}` {
		t.Fatalf("meta.json: %q %v", body, err)
	}
	if entries, _ := os.ReadDir(inputs); len(entries) != 1 {
		t.Fatalf("left in inputs: %v", entries)
	}
}

func TestAPackNotAsOrderedLeavesNothingUnpacked(t *testing.T) {
	ctx := context.Background()
	p := packedOnDurable(t, "obj_r")
	body, err := os.ReadFile(filepath.Join(p.month, "obj_r"+packSuffix))
	if err != nil {
		t.Fatal(err)
	}
	list, err := os.ReadFile(filepath.Join(p.month, "obj_r"+packSuffix+manifestSuffix))
	if err != nil {
		t.Fatal(err)
	}
	damaged := bytes.Clone(body)
	damaged[len(damaged)/2] ^= 0xff
	for id, pack := range map[string][]byte{"obj_sum": body, "obj_damaged": damaged, "obj_longer": append(bytes.Clone(body), 0)} {
		for name, b := range map[string][]byte{id + packSuffix: pack, id + packSuffix + manifestSuffix: list} {
			if err := os.WriteFile(filepath.Join(p.month, name), b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	var logs bytes.Buffer
	e := storesExecutor(t, &fakeFetches{}, &logs)
	scratch := servedStore{decl: machine.Store{ID: "c-scratch", Class: machine.StoreVolatile, Root: p.volatile}, fs: localStoreFS{}, usable: true}
	e.storeWork().stores = []servedStore{scratch, p.durableStore()}
	served := map[string]servedStore{"e-durable": p.durableStore()}
	for _, tc := range []struct {
		id       string
		sha      string
		mismatch bool
	}{
		{"obj_sum", strings.Repeat("0", 64), true},
		{"obj_longer", p.res.packSHA256, true},
		{"obj_damaged", p.res.packSHA256, false},
	} {
		order := p.order
		order.ObjectID, order.PackSHA256 = tc.id, tc.sha
		_, err := e.storeWork().fetchOne(ctx, scratch, order, served)
		if err == nil || tc.mismatch && !errors.Is(err, errCopyMismatch) {
			t.Fatalf("%s: %v", tc.id, err)
		}
		inputs := filepath.Join(p.volatile, inputsDirName)
		for _, left := range []string{tc.id, tc.id + partialSuffix, tc.id + packSuffix + partialSuffix} {
			if exists(filepath.Join(inputs, left)) {
				t.Fatalf("%s: %s left", tc.id, left)
			}
		}
		if tc.mismatch && exists(filepath.Join(inputs, tc.id+packSuffix+manifestSuffix+partialSuffix)) {
			t.Fatalf("%s: its file list left", tc.id)
		}
	}
	if _, err := e.storeWork().fetchOne(ctx, scratch, p.order, served); err != nil {
		t.Fatalf("the pack as ordered: %v", err)
	}
}
