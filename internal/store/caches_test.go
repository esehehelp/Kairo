package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
)

// A project's cache on a volatile store is reported with its bytes and
// removed only while no lease of its project is live on the node: one
// unused for 14 days whatever the room, others when the store is short of
// room, the least recently used first. One kept (in use after all) is not
// ordered again for a while; one evicted is forgotten (issue #54 (c)).
func TestAProjectsCacheGoesWhenUnusedOrShortOfRoom(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	addTestDisk(t, store, "node", "D:")
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "vol-exec", NodeID: "node", Kind: "local", Attributes: json.RawMessage(`{}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareTestStore(t, store, machine.Store{ID: "d-vol", Class: machine.StoreVolatile, Node: "node", Executor: "vol-exec", Root: "D:/kairo", Filesystem: "D:"})
	scope := map[string]string{}
	exec := map[string]string{}
	for _, p := range []string{"old", "a", "b", "busy"} {
		e, _, err := store.SubmitExecution(ctx, ExecutionSpec{ClientRequestID: p, Scope: ScopePath{Project: p, Queue: "q", Task: "t"},
			Argv: []string{"run"}, CWD: "/w", ExecutorSelector: json.RawMessage(`{"labels":{}}`)})
		if err != nil {
			t.Fatal(err)
		}
		scope[p], exec[p] = e.ProjectScopeID, e.ID
	}
	report := func(free int64, caches map[string]int64) {
		t.Helper()
		total := int64(10000)
		if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "d-vol", ExecutorID: "vol-exec", Root: "D:/kairo", Usable: true,
			TotalBytes: &total, FreeBytes: &free, Caches: caches, CachesScanned: true}); err != nil {
			t.Fatal(err)
		}
	}
	report(5000, map[string]int64{scope["old"]: 100, scope["a"]: 200, scope["b"]: 300, scope["busy"]: 400, "not a project!": 9})
	var n int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM project_caches`).Scan(&n); err != nil || n != 4 {
		t.Fatalf("caches recorded %d %v", n, err)
	}
	ago := func(project string, d time.Duration) {
		t.Helper()
		if _, err := store.testExec(`UPDATE project_caches SET first_seen_at=$1 WHERE project_scope_id=$2`, time.Now().UTC().Add(-d).Format(time.RFC3339Nano), scope[project]); err != nil {
			t.Fatal(err)
		}
	}
	ago("old", 20*24*time.Hour)
	ago("a", 3*24*time.Hour)
	ago("b", 2*24*time.Hour)
	ago("busy", 30*24*time.Hour)
	// busy has a live lease on the node: never ordered
	if _, err := store.testExec(`INSERT INTO leases(id,execution_id,executor_id,coordination_epoch,state,created_at) VALUES('lease-busy',$1,'vol-exec',1,'active',$2)`, exec["busy"], now()); err != nil {
		t.Fatal(err)
	}
	evictions := func() string {
		t.Helper()
		orders, err := store.EvictionsToMake(ctx, "vol-exec")
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, o := range orders {
			name := o.ObjectID
			for p, id := range scope {
				if id == o.ObjectID {
					name = p
				}
			}
			got = append(got, o.Kind+":"+name)
		}
		return strings.Join(got, ",")
	}
	// room enough: only the one unused for 14 days goes
	if got := evictions(); got != "cache:old" {
		t.Fatalf("evictions with room: %s", got)
	}
	settle := func(project string, evicted bool) {
		t.Helper()
		s := data.EvictionSettled{ObjectID: scope[project], Kind: data.EvictCache, StoreID: "d-vol", ExecutorID: "vol-exec", Evicted: evicted}
		if !evicted {
			s.Reason = "not evicted: an attempt still runs in it"
		}
		if err := store.SettleEviction(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	settle("old", true)
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM project_caches WHERE project_scope_id=$1`, scope["old"]).Scan(&n); err != nil || n != 0 {
		t.Fatalf("an evicted cache is still recorded: %d %v", n, err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM coordination_events WHERE event_type='evicted' AND aggregate_id=$1`, scope["old"]).Scan(&n); err != nil || n != 1 {
		t.Fatalf("evicted events %d %v", n, err)
	}
	// a was used an hour ago (an attempt of a had its scratch there): its
	// use, not when it was first found, says how recent it is
	if _, err := store.testExec(`INSERT INTO attempts(id,execution_id,state,executor_id,coordination_epoch) VALUES('att-a',$1,'exited','vol-exec',1)`, exec["a"]); err != nil {
		t.Fatal(err)
	}
	hourAgo := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)
	if _, err := store.testExec(`INSERT INTO attempt_scratch(attempt_id,store_id,executor_id,root,path,state,bytes,created_at,updated_at) VALUES('att-a','d-vol','vol-exec','D:/kairo','D:/kairo/scratch/att-a','deleted',0,$1,$1)`, hourAgo); err != nil {
		t.Fatal(err)
	}
	// short of room (floor 1000, 200 short): the least recently used, b
	report(800, map[string]int64{scope["a"]: 200, scope["b"]: 300, scope["busy"]: 400})
	if _, err := store.testExec(`UPDATE store_observations SET observed_at='2000-01-01T00:00:00Z' WHERE store_id='d-vol'`); err != nil {
		t.Fatal(err)
	}
	if got := evictions(); got != "cache:b" {
		t.Fatalf("evictions short of room: %s", got)
	}
	// kept (in use after all): a next, b not again for a while
	settle("b", false)
	if got := evictions(); got != "cache:a" {
		t.Fatalf("after b was kept: %s", got)
	}
	settle("a", true)
	if got := evictions(); got != "" {
		t.Fatalf("b kept lately, busy live, ordered: %s", got)
	}
	// a report no longer finding a cache forgets it
	report(800, map[string]int64{scope["busy"]: 400})
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM project_caches`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("caches after a report without them: %d %v", n, err)
	}
}
