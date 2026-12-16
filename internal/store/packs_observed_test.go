package store

import (
	"context"
	"slices"
	"testing"

	"kairo/internal/store/data"
)

func TestPacksNoRecordNeedsAreCountedAndOnlyThoseItsRecordsSayAreDoneAreRemoved(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	for id, set := range map[string]string{
		"obj_needed":    `source_state='present'`,
		"obj_done":      `source_state='deleted'`,
		"obj_evicted":   `source_state='evicted',lifecycle='temporal'`,
		"obj_waiting":   `kind='output',source_state='kept'`,
		"obj_abandoned": `state='abandoned',source_state='kept'`,
		"obj_elsewhere": `store_id='e-durable',root='E:/kairo',source_state='deleted'`,
		"obj_reading":   `source_state='deleted'`,
	} {
		importProjectObject(t, store, id, set)
	}
	if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at) VALUES('obj_reading','e-durable','win-exec','E:/kairo','202612','copying',$1,$1)`, now()); err != nil {
		t.Fatal(err)
	}
	total, free := int64(100<<30), int64(50<<30)
	packs := map[string]int64{"obj_needed": 1, "obj_done": 2, "obj_evicted": 4, "obj_waiting": 8, "obj_abandoned": 16, "obj_elsewhere": 32, "obj_reading": 64, "obj_unknown": 128}
	remove, err := store.ObserveStore(ctx, data.StoreObservation{StoreID: "d-scratch", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free, Packs: packs, PacksScanned: true})
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(remove)
	if !slices.Equal(remove, []string{"obj_done", "obj_evicted"}) {
		t.Fatalf("packs to remove %v: only those whose own records say they are done", remove)
	}
	stores, err := store.ListStoreStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(stores, func(s data.StoreStatus) bool { return s.ID == "d-scratch" })
	if i < 0 || stores[i].UnrecordedPacks != 5 || stores[i].UnrecordedPackBytes != 2+4+16+32+128 || stores[i].ExternalBytes == nil || *stores[i].ExternalBytes != (50<<30)-(2+4+16+32+128) {
		t.Fatalf("store status %+v: packs no record needs are counted, not folded into external bytes", stores[i])
	}
	if remove, err = store.ObserveStore(ctx, data.StoreObservation{StoreID: "d-scratch", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil || len(remove) != 0 {
		t.Fatalf("an observation that did not scan packs: %v %v", remove, err)
	}
}
