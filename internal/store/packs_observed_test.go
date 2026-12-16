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

func TestNoPackARecordStillNeedsIsRemoved(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	if err := store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}
	var execution string
	if err := store.db.QueryRow(`SELECT id FROM execution_requests WHERE project_scope_id=(SELECT id FROM coordination_scopes WHERE kind='project' AND external_key='imp') LIMIT 1`).Scan(&execution); err != nil {
		t.Fatal(err)
	}
	done := `source_state='deleted'`
	cases := map[string]struct {
		set, then string
	}{
		"obj_packing":   {set: `state='packing',pack_path=NULL`},
		"obj_transfer":  {set: `source_state='deleted',transfer_state='packed'`},
		"obj_present":   {set: `source_state='present'`},
		"obj_deleting":  {set: `source_state='deleting'`},
		"obj_brought":   {set: `kind='output',lifecycle='temporal',source_state='present',transfer_state=NULL,pack_path=NULL`},
		"obj_gone":      {set: `source_state='deleted',source_reason='` + data.InputGonePrefix + ` (found missing)'`},
		"obj_waiting":   {set: `kind='output',source_state='kept'`},
		"obj_copied":    {set: done, then: `INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,source_store_id,created_at,updated_at) VALUES($1,'e-durable','win-exec','E:/kairo','202612','copying','d-scratch',$2,$2)`},
		"obj_copied_of": {set: done, then: `INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at) VALUES($1,'e-durable','win-exec','E:/kairo','202612','copying',$2,$2)`},
		"obj_fetched":   {set: done, then: `INSERT INTO object_placements(object_id,store_id,executor_id,root,path,state,source_store_id,created_at,updated_at) VALUES($1,'e-durable','win-exec','E:/kairo','E:/kairo/inputs/x','fetching','d-scratch',$2,$2)`},
		"obj_landing":   {set: done, then: `INSERT INTO output_landings(execution_id,run_id,reason,from_run_id,object_id,node_id,state,source_store_id,created_at,updated_at) VALUES('` + execution + `','run','checkpoint','from',$1,'node','bringing','d-scratch',$2,$2)`},
	}
	packs := map[string]int64{}
	for id, c := range cases {
		importProjectObject(t, store, id, c.set)
		if c.then != "" {
			if _, err := store.testExec(c.then, id, now()); err != nil {
				t.Fatalf("%s: %v", id, err)
			}
		}
		packs[id] = 1
	}
	total, free := int64(100<<30), int64(50<<30)
	remove, err := store.ObserveStore(ctx, data.StoreObservation{StoreID: "d-scratch", ExecutorID: "win-exec", Root: "D:/kairo", Usable: true, TotalBytes: &total, FreeBytes: &free, Packs: packs, PacksScanned: true})
	if err != nil || len(remove) != 0 {
		t.Fatalf("packs a record still needs, to remove: %v %v", remove, err)
	}
	stores, err := store.ListStoreStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if i := slices.IndexFunc(stores, func(s data.StoreStatus) bool { return s.ID == "d-scratch" }); i < 0 || stores[i].UnrecordedPacks != 0 {
		t.Fatalf("packs a record needs counted as no record's: %+v", stores[i])
	}
}
