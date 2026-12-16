package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
)

func TestPollsWithNothingToHandOutDoNotTakeTheWriterLock(t *testing.T) {
	store := importFixture(t)
	ctx := context.Background()
	self := FabricSelf{PublicKey: fabricKey('a'), ListenPort: 51820, ProbePort: 7485, Routing: true, Egress: &FabricEgress{Ready: true}}
	polls := map[string]func() error{
		"packs-to-make":     func() error { _, err := store.PacksToMake(ctx, "executor"); return err },
		"copies-to-make":    func() error { _, err := store.CopiesToMake(ctx, "executor"); return err },
		"fetches-to-make":   func() error { _, err := store.FetchesToMake(ctx, "executor"); return err },
		"evictions-to-make": func() error { _, err := store.EvictionsToMake(ctx, "executor", nil); return err },
		"deletions-to-make": func() error { _, err := store.DeletionsToMake(ctx, "executor"); return err },
		"fabric sync": func() error {
			view, err := store.SyncFabric(ctx, "node", FabricPlan{Prefix: "10.66.0.0/16", SegmentPrefix: "10.67.0.0/16", ASN: 65000}, self)
			if err == nil && (view.Routing == nil || view.Egress == "") {
				t.Fatalf("a routing node with egress, no service segment: %+v", view)
			}
			return err
		},
	}
	for name, poll := range polls {
		if err := poll(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	var reported string
	if err := store.db.QueryRow(`SELECT egress_reported_at FROM fabric_nodes WHERE node_id='node'`).Scan(&reported); err != nil {
		t.Fatal(err)
	}
	for name, poll := range polls {
		store.WriterLockHolds()
		if err := poll(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if holds, _ := store.WriterLockHolds(); len(holds) != 0 {
			t.Errorf("%s with nothing to hand out took the writer lock: %+v", name, holds)
		}
	}
	var again string
	if err := store.db.QueryRow(`SELECT egress_reported_at FROM fabric_nodes WHERE node_id='node'`).Scan(&again); err != nil || again <= reported {
		t.Fatalf("egress reported at %s, then %s: %v", reported, again, err)
	}
}

func TestReadFirstWritesOnlyUnderTheWriterLock(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	for name, run := range map[string]func(*sql.Tx) error{
		"a write": func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `INSERT INTO coordination_events(event_type,aggregate_type,aggregate_id,payload_json,created_at) VALUES('read_first','test','a','{}',$1)`, now())
			return err
		},
		"a write whose refusal is swallowed": func(tx *sql.Tx) error {
			_, _ = tx.ExecContext(ctx, `INSERT INTO coordination_events(event_type,aggregate_type,aggregate_id,payload_json,created_at) VALUES('read_first','test','b','{}',$1)`, now())
			return nil
		},
	} {
		store.WriterLockHolds()
		if err := dbtx.ReadFirst(ctx, store.db, run); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if holds, _ := store.WriterLockHolds(); len(holds) != 1 || holds[0].Count != 1 {
			t.Fatalf("%s: writer lock holds %+v", name, holds)
		}
	}
	var n int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM coordination_events WHERE event_type='read_first'`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("%d writes committed: %v", n, err)
	}
}

func TestPollsRacingToHandOutOneOrderHandItOutOnce(t *testing.T) {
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
	insertPacked(t, store, "obj_local", "executor", "d-scratch", "D:/kairo", strings.Repeat("aa", 32))
	const polls = 8
	var wg sync.WaitGroup
	handed := make(chan int, polls)
	errs := make(chan error, polls)
	for range polls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			orders, err := store.CopiesToMake(ctx, "durable-exec")
			if err != nil {
				errs <- err
				return
			}
			handed <- len(copiesOnly(orders))
		}()
	}
	wg.Wait()
	close(errs)
	close(handed)
	for err := range errs {
		t.Fatal(err)
	}
	var rows, ordered int
	if err := store.db.QueryRow(`SELECT (SELECT COUNT(*) FROM object_copies WHERE object_id='obj_local'),(SELECT COUNT(*) FROM coordination_events WHERE event_type='copy_ordered' AND aggregate_id='obj_local')`).Scan(&rows, &ordered); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || ordered != 1 {
		t.Fatalf("%d concurrent polls ordered %d copies with %d copy_ordered events", polls, rows, ordered)
	}
	for n := range handed {
		if n != 1 {
			t.Fatalf("a poll handed out %d copies of the one ordered", n)
		}
	}
}

func TestReadFirstFailsWithoutTheWriterLockOnAnErrorOfItsOwn(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	store.WriterLockHolds()
	if err := dbtx.ReadFirst(ctx, store.db, func(*sql.Tx) error { return ErrNotFound }); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err %v", err)
	}
	if holds, _ := store.WriterLockHolds(); len(holds) != 0 {
		t.Fatalf("a read that failed on its own took the writer lock to fail again: %+v", holds)
	}
}

func TestAnEgressReportNeverSetsItsTimeBack(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	self := FabricSelf{PublicKey: fabricKey('a'), ListenPort: 51820, ProbePort: 7485, Routing: true, Egress: &FabricEgress{Ready: true}}
	plan := FabricPlan{Prefix: "10.66.0.0/16"}
	if _, err := store.SyncFabric(ctx, "node", plan, self); err != nil {
		t.Fatal(err)
	}
	later := time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)
	if _, err := store.testExec(`UPDATE fabric_nodes SET egress_reported_at=$1 WHERE node_id='node'`, later); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SyncFabric(ctx, "node", plan, self); err != nil {
		t.Fatal(err)
	}
	var at string
	if err := store.db.QueryRow(`SELECT egress_reported_at FROM fabric_nodes WHERE node_id='node'`).Scan(&at); err != nil || at != later {
		t.Fatalf("egress reported at %s, set back from %s: %v", at, later, err)
	}
}
