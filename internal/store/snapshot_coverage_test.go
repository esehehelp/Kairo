package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

// A run snapshot with a copy on a durable store beside its run's output's
// copy is checked against it, once, by the executor serving the store:
// covered, it is dropped (its copies then removed as a dropped object's,
// its file list sent first); not, kept. A snapshot whose run has no output
// yet is not checked, nor is a report taken from an executor not serving
// the store.
func TestARunSnapshotItsOutputCoversIsDropped(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "durable-exec", NodeID: "node", Kind: "windows", Attributes: json.RawMessage(`{"environment":"windows"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store,
		machine.Store{ID: "e-durable", Class: machine.StoreDurable, Node: "node", Executor: "durable-exec", Root: "E:/kairo", Filesystem: "D:"},
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "durable-exec", Root: "D:/kairo", Filesystem: "D:"},
	)
	sha := strings.Repeat("ab", 32)
	object := func(id, kind, source string) {
		t.Helper()
		insertPacked(t, store, id, "executor", "d-scratch", "D:/kairo", sha)
		if _, err := store.testExec(`UPDATE data_objects SET kind=$2,source_id=$3 WHERE id=$1`, id, kind, source); err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
			VALUES($1,'e-durable','durable-exec','E:/kairo','202611','verified',$2,$2,$2)`, id, now()); err != nil {
			t.Fatal(err)
		}
	}
	object("obj_out", data.ObjectOutput, "exe_1")
	object("obj_s1", data.ObjectRunSnapshot, "exe_1~1")
	object("obj_s2", data.ObjectRunSnapshot, "exe_1~2")
	object("obj_s9", data.ObjectRunSnapshot, "exe_9~1") // its run has no output yet
	checks := func() map[string]*data.CoverCheck {
		t.Helper()
		orders, err := store.CopiesToMake(ctx, "durable-exec")
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]*data.CoverCheck{}
		for _, o := range orders {
			if o.CoveredBy != nil {
				out[o.ObjectID] = o.CoveredBy
			}
		}
		return out
	}
	got := checks()
	if len(got) != 2 || got["obj_s1"] == nil || got["obj_s1"].OutputID != "obj_out" || got["obj_s1"].OutputMonth != "202611" || got["obj_s2"] == nil {
		t.Fatalf("checks %+v", got)
	}
	if err := store.RecordCoverage(ctx, "executor", "obj_s1", "e-durable", "obj_out", true); !errors.Is(err, data.ErrCoverageRefused) {
		t.Fatalf("a report from an executor not serving the store: %v", err)
	}
	if err := store.RecordCoverage(ctx, "durable-exec", "obj_out", "e-durable", "obj_out", true); !errors.Is(err, data.ErrCoverageRefused) {
		t.Fatalf("a report of no snapshot: %v", err)
	}
	if err := store.RecordCoverage(ctx, "durable-exec", "obj_s1", "e-durable", "obj_out", true); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordCoverage(ctx, "durable-exec", "obj_s2", "e-durable", "obj_out", false); err != nil {
		t.Fatal(err)
	}
	// covered by an output dropped since it was checked: kept
	object("obj_s3", data.ObjectRunSnapshot, "exe_1~3")
	if _, err := store.testExec(`UPDATE data_objects SET dropped_at='2026-11-29T00:00:00Z' WHERE id='obj_out'`); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordCoverage(ctx, "durable-exec", "obj_s3", "e-durable", "obj_out", true); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET dropped_at=NULL WHERE id='obj_out'`); err != nil {
		t.Fatal(err)
	}
	state := func(id string) (lifecycle string, dropped bool) {
		t.Helper()
		if err := store.db.QueryRowContext(ctx, `SELECT lifecycle,dropped_at IS NOT NULL FROM data_objects WHERE id=$1`, id).Scan(&lifecycle, &dropped); err != nil {
			t.Fatal(err)
		}
		return lifecycle, dropped
	}
	if l, d := state("obj_s1"); l != data.LifecycleTemporal || !d {
		t.Fatalf("covered: %s dropped %v", l, d)
	}
	if l, d := state("obj_s2"); l != data.LifecycleDurable || d {
		t.Fatalf("not covered: %s dropped %v", l, d)
	}
	if l, d := state("obj_s3"); l != data.LifecycleDurable || d {
		t.Fatalf("covered by an output dropped since: %s dropped %v", l, d)
	}
	if got = checks(); len(got) != 0 {
		t.Fatalf("checked again: %+v", got)
	}
	orders, err := store.CopiesToMake(ctx, "durable-exec")
	if err != nil {
		t.Fatal(err)
	}
	dropping := false
	for _, o := range orders {
		dropping = dropping || o.ObjectID == "obj_s1" && o.Drop && o.SendList
	}
	if !dropping {
		t.Fatalf("the covered snapshot's copy is not removed as a dropped object's: %+v", orders)
	}
}
