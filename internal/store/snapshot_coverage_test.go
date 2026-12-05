package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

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
	object("obj_s9", data.ObjectRunSnapshot, "exe_9~1")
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
	if err := store.RecordCoverage(ctx, "executor", "obj_s1", "e-durable", "obj_out", 0, true); !errors.Is(err, data.ErrCoverageRefused) {
		t.Fatalf("a report from an executor not serving the store: %v", err)
	}
	if err := store.RecordCoverage(ctx, "durable-exec", "obj_out", "e-durable", "obj_out", 0, true); !errors.Is(err, data.ErrCoverageRefused) {
		t.Fatalf("a report of no snapshot: %v", err)
	}
	if err := store.RecordCoverage(ctx, "durable-exec", "obj_s1", "e-durable", "obj_out", 0, true); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordCoverage(ctx, "durable-exec", "obj_s2", "e-durable", "obj_out", 0, false); err != nil {
		t.Fatal(err)
	}
	object("obj_s3", data.ObjectRunSnapshot, "exe_1~3")
	if _, err := store.testExec(`UPDATE data_objects SET dropped_at='2026-11-29T00:00:00Z' WHERE id='obj_out'`); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordCoverage(ctx, "durable-exec", "obj_s3", "e-durable", "obj_out", 0, true); err != nil {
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

func TestARunSnapshotOfNoFileIsDropped(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	declareTestStore(t, store, machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Root: "D:/kairo", Filesystem: "D:"})
	ctx := context.Background()
	sha := strings.Repeat("cd", 32)
	snapshot := func(id, source string, files int) {
		t.Helper()
		insertPacked(t, store, id, "executor", "d-scratch", "D:/kairo", sha)
		if _, err := store.testExec(`UPDATE data_objects SET kind='run-snapshot',source_id=$2,files=$3,lifecycle='durable' WHERE id=$1`, id, source, files); err != nil {
			t.Fatal(err)
		}
	}
	snapshot("obj_empty", "exe_1~1", 0)
	snapshot("obj_full", "exe_1~2", 3)
	snapshot("obj_other", "exe_2~1", 0)
	snapshot("obj_kept_listed", "exe_1~3", 0)
	snapshot("obj_kept_unlisted", "exe_1~4", 0)
	if _, err := store.testExec(`UPDATE data_objects SET executor_id='durable-exec' WHERE id='obj_other'`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE data_objects SET checkpoint_command_id=id,present_listed=(id='obj_kept_listed') WHERE id IN('obj_kept_listed','obj_kept_unlisted')`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PacksToMake(ctx, "executor"); err != nil {
		t.Fatal(err)
	}
	state := func(id string) (string, bool) {
		t.Helper()
		var lifecycle string
		var dropped bool
		if err := store.db.QueryRowContext(ctx, `SELECT lifecycle,dropped_at IS NOT NULL FROM data_objects WHERE id=$1`, id).Scan(&lifecycle, &dropped); err != nil {
			t.Fatal(err)
		}
		return lifecycle, dropped
	}
	if l, d := state("obj_empty"); l != data.LifecycleTemporal || !d {
		t.Fatalf("a snapshot of no file: %s dropped %v", l, d)
	}
	if l, d := state("obj_full"); l != data.LifecycleDurable || d {
		t.Fatalf("a snapshot of files: %s dropped %v", l, d)
	}
	if l, d := state("obj_other"); l != data.LifecycleDurable || d {
		t.Fatalf("another executor's snapshot: %s dropped %v", l, d)
	}
	if l, d := state("obj_kept_listed"); l != data.LifecycleDurable || d {
		t.Fatalf("a kept checkpoint's snapshot listing what its output held: %s dropped %v", l, d)
	}
	if l, d := state("obj_kept_unlisted"); l != data.LifecycleTemporal || !d {
		t.Fatalf("a kept checkpoint's snapshot of no file and no list: %s dropped %v", l, d)
	}
	var reason string
	if err := store.db.QueryRowContext(ctx, `SELECT payload_json::json->>'reason' FROM coordination_events WHERE event_type='data_dropped' AND aggregate_id='obj_empty'`).Scan(&reason); err != nil || reason != "it holds no file" {
		t.Fatalf("drop event %q %v", reason, err)
	}
}

func TestASnapshotAtOrBeforeAKeptCheckpointsIsNotDroppedForItsOutput(t *testing.T) {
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
	for id, source := range map[string]string{"obj_out": "exe_1", "obj_s1": "exe_1~1", "obj_s2": "exe_1~2", "obj_s3": "exe_1~3"} {
		insertPacked(t, store, id, "executor", "d-scratch", "D:/kairo", sha)
		kind := data.ObjectRunSnapshot
		if id == "obj_out" {
			kind = data.ObjectOutput
		}
		if _, err := store.testExec(`UPDATE data_objects SET kind=$2,source_id=$3 WHERE id=$1`, id, kind, source); err != nil {
			t.Fatal(err)
		}
		if _, err := store.testExec(`INSERT INTO object_copies(object_id,store_id,executor_id,root,month,state,created_at,updated_at,verified_at)
			VALUES($1,'e-durable','durable-exec','E:/kairo','202611','verified',$2,$2,$2)`, id, now()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.testExec(`UPDATE data_objects SET checkpoint_command_id='cmd_kept' WHERE id='obj_s2'`); err != nil {
		t.Fatal(err)
	}
	orders, err := store.CopiesToMake(ctx, "durable-exec")
	if err != nil {
		t.Fatal(err)
	}
	checked := map[string]bool{}
	for _, o := range orders {
		if o.CoveredBy != nil {
			checked[o.ObjectID] = true
		}
	}
	if checked["obj_s1"] || checked["obj_s2"] || !checked["obj_s3"] {
		t.Fatalf("checked against the output: %v", checked)
	}
	for _, id := range []string{"obj_s1", "obj_s2", "obj_s3"} {
		if err := store.RecordCoverage(ctx, "durable-exec", id, "e-durable", "obj_out", 0, true); err != nil {
			t.Fatal(err)
		}
	}
	dropped := func(id string) bool {
		t.Helper()
		var gone bool
		if err := store.db.QueryRowContext(ctx, `SELECT dropped_at IS NOT NULL FROM data_objects WHERE id=$1`, id).Scan(&gone); err != nil {
			t.Fatal(err)
		}
		return gone
	}
	if dropped("obj_s1") || dropped("obj_s2") || !dropped("obj_s3") {
		t.Fatalf("dropped s1 %v, s2 %v, s3 %v", dropped("obj_s1"), dropped("obj_s2"), dropped("obj_s3"))
	}
}

func TestTheSnapshotRunAndSequenceAreReadInSQLAsInGo(t *testing.T) {
	store := openCoordinationStore(t)
	for _, c := range []struct {
		source, run string
		seq         int64
	}{{"exe_a~3", "exe_a", 3}, {"exe_a-rank1~12", "exe_a-rank1", 12}, {"exe_a", "exe_a", 0}, {"exe_a~x", "exe_a", 0}} {
		var run string
		var seq sql.NullInt64
		if err := store.db.QueryRow(`SELECT snapshot_run($1),snapshot_seq($1)`, c.source).Scan(&run, &seq); err != nil {
			t.Fatal(err)
		}
		if run != c.run || seq.Int64 != c.seq || seq.Valid != (c.seq > 0) {
			t.Fatalf("%s: run %q seq %v, want %q %d", c.source, run, seq, c.run, c.seq)
		}
		if c.seq > 0 && data.RunOfSnapshot(c.source) != run {
			t.Fatalf("%s: run in Go %q, in SQL %q", c.source, data.RunOfSnapshot(c.source), run)
		}
	}
}
