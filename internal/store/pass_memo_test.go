package store

import (
	"context"
	"database/sql"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"

	"kairo/internal/machine"
	"kairo/internal/pgtest"
	"kairo/internal/store/data"
)

type queryCount struct{ n atomic.Int64 }

func (c *queryCount) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.n.Add(1)
	return ctx
}

func (c *queryCount) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestAPlanningPassWeighsEachStoresEvictablesOnce(t *testing.T) {
	queries := &queryCount{}
	store, err := open(pgtest.DSN(t), true, queries)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	addTestDisk(t, store, "node", "F:")
	ctx := context.Background()
	if _, err := store.ApplyMachines(ctx, storesSpec(
		machine.Store{ID: "d-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "D:/kairo", Filesystem: "D:"},
		machine.Store{ID: "f-scratch", Class: machine.StoreVolatile, Node: "node", Executor: "executor", Root: "F:/kairo", Filesystem: "F:"},
	), false); err != nil {
		t.Fatal(err)
	}
	for _, s := range []struct{ id, root string }{{"d-scratch", "D:/kairo"}, {"f-scratch", "F:/kairo"}} {
		free, total := int64(500<<30), int64(1<<40)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: s.id, ExecutorID: "executor", Root: s.root, Usable: true, FreeBytes: &free, TotalBytes: &total}); err != nil {
			t.Fatal(err)
		}
	}
	measure := func(ctx context.Context) (rooms, again, evictable int64) {
		t.Helper()
		tx, err := store.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		declared, err := data.DeclaredStores(ctx, tx)
		if err != nil {
			t.Fatal(err)
		}
		step := func(run func() error) int64 {
			before := queries.n.Load()
			if err := run(); err != nil {
				t.Fatal(err)
			}
			return queries.n.Load() - before
		}
		rooms = step(func() error { _, err := inputRoomsTx(ctx, tx, declared); return err })
		again = step(func() error { _, err := inputRoomsTx(ctx, tx, declared); return err })
		evictable = step(func() error {
			_, err := data.EvictableTx(ctx, tx, declared, []string{"d-scratch", "f-scratch"})
			return err
		})
		return rooms, again, evictable
	}
	plainRooms, plainAgain, plainEvictable := measure(ctx)
	if plainRooms == 0 || plainAgain != plainRooms || plainEvictable == 0 {
		t.Fatalf("outside a pass: rooms %d, again %d, evictable %d queries", plainRooms, plainAgain, plainEvictable)
	}
	rooms, again, evictable := measure(withRoomsMemo(data.WithPassMemo(ctx)))
	if rooms != plainRooms || again != 0 || evictable >= plainEvictable {
		t.Fatalf("within a pass: rooms %d (alone %d), again %d, evictable %d (alone %d) queries", rooms, plainRooms, again, evictable, plainEvictable)
	}
	cached := store.WithRoomsCache(ctx)
	if first, _, _ := measure(withRoomsMemo(data.WithPassMemo(cached))); first != plainRooms {
		t.Fatalf("the first pass with the cache: rooms %d queries, want %d", first, plainRooms)
	}
	if next, _, _ := measure(withRoomsMemo(data.WithPassMemo(cached))); next != 0 {
		t.Fatalf("the next pass within %s weighed the rooms again: %d queries", roomsCacheLife, next)
	}
	store.rooms.mu.Lock()
	store.rooms.at = store.rooms.at.Add(-2 * roomsCacheLife)
	store.rooms.mu.Unlock()
	if later, _, _ := measure(withRoomsMemo(data.WithPassMemo(cached))); later != plainRooms {
		t.Fatalf("a pass after %s took the old rooms: %d queries, want %d", roomsCacheLife, later, plainRooms)
	}
}
