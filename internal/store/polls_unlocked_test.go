package store

import (
	"context"
	"database/sql"
	"testing"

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
