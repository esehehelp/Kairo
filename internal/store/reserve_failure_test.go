package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/dbtx"
)

func observeNodeResource(t *testing.T, store *Store, node, id, kind, identity string, total, free int64) {
	t.Helper()
	ctx := context.Background()
	if err := store.UpsertResourceInstance(ctx, ResourceInstance{ID: id, NodeID: node, ProviderID: "gpu-provider", Kind: kind, StableIdentity: identity, Binding: json.RawMessage(`{}`), AdminState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	if err := store.RecordObservation(ctx, Observation{ResourceID: id, ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: at.Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
}

func scratchContainerSpec(name string, scratch int64) ExecutionSpec {
	spec := schedulerExecutionSpec(name)
	spec.Image = testImagePin
	spec.Exclusive, spec.Checkpointable, spec.Preemptible = []ExclusiveRequest{}, false, false
	spec.Capacity.Disks = []DiskRequest{{ReserveBytes: scratch}}
	return spec
}

func TestAWslcContainerWhoseScratchIsOnTheContainersStoreTakesOneDiskItemOfBoth(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertExecutor(ctx, Executor{ID: "win", NodeID: "node", Kind: "wslc", Attributes: json.RawMessage(`{"environment":"wsl2","runtime":"wslc"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	observeNodeResource(t, store, "node", "ram", "ram", "physical-memory", 64<<30, 40<<30)
	observeNodeResource(t, store, "node", "f", "disk", "F:", 100<<30, 30<<30)
	declareTestStore(t, store, machine.Store{ID: "f-volatile", Class: machine.StoreVolatile, Node: "node", Root: "F:/_kairo-volatile", Filesystem: "F:", Containers: true})
	total, free := int64(100<<30), int64(30<<30)
	if err := store.RecordStoreObservation(ctx, data.StoreObservation{StoreID: "f-volatile", ExecutorID: "win", Root: "F:/_kairo-volatile", Usable: true, TotalBytes: &total, FreeBytes: &free}); err != nil {
		t.Fatal(err)
	}
	first, _, err := store.SubmitExecution(ctx, scratchContainerSpec("first", 4<<30))
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "win")
	if err != nil || reservation == nil || reservation.Execution.ID != first.ID {
		t.Fatalf("first not reserved: %+v %v", reservation, err)
	}
	var rows int
	var reserved int64
	if err := store.db.QueryRow(`SELECT COUNT(*),COALESCE(SUM(quantity),0) FROM lease_items WHERE lease_id=$1 AND kind='disk' AND filesystem='F:'`, reservation.Lease.ID).Scan(&rows, &reserved); err != nil || rows != 1 || reserved != 4<<30+2<<30 {
		t.Fatalf("disk items on F:: %d rows, %d bytes, %v", rows, reserved, err)
	}
	second, _, err := store.SubmitExecution(ctx, scratchContainerSpec("second", 18<<30))
	if err != nil {
		t.Fatal(err)
	}
	if r, err := store.ReserveNext(ctx, "win"); err != nil || r != nil {
		t.Fatalf("second placed though its scratch and the container's reserve together pass what F: keeps free: %+v %v", r, err)
	}
	if reason, detail := waitOf(t, store, second.ID); reason != "insufficient_disk" || !strings.Contains(detail, "f-volatile") {
		t.Fatalf("wait %s %s", reason, detail)
	}
}

func TestACandidateWhoseReservationFailsWaitsAndTheNextIsReserved(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	observeNodeResource(t, store, "node", "ram", "ram", "physical-memory", 64<<30, 40<<30)
	submit := func(name string) string {
		t.Helper()
		spec := schedulerExecutionSpec(name)
		spec.Exclusive, spec.Checkpointable, spec.Preemptible = []ExclusiveRequest{}, false, false
		e, _, err := store.SubmitExecution(ctx, spec)
		if err != nil {
			t.Fatal(err)
		}
		return e.ID
	}
	first := submit("first")
	second := submit("second")
	for _, query := range []string{
		`CREATE FUNCTION refuse_lease() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused for the test'; END; $$`,
		`CREATE TRIGGER refuse_lease BEFORE INSERT ON leases FOR EACH ROW WHEN (NEW.execution_id='` + first + `') EXECUTE FUNCTION refuse_lease()`,
	} {
		if _, err := store.testExec(query); err != nil {
			t.Fatal(err)
		}
	}
	reservation, err := store.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil || reservation.Execution.ID != second {
		t.Fatalf("second not reserved past the failing first: %+v %v", reservation, err)
	}
	if reason, detail := waitOf(t, store, first); reason != "reservation_failed" || !strings.Contains(detail, "refused for the test") {
		t.Fatalf("first's wait %s %s", reason, detail)
	}
	var leases int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM leases WHERE execution_id=$1`, first).Scan(&leases); err != nil || leases != 0 {
		t.Fatalf("first's leases: %d %v", leases, err)
	}
}

func TestWorkPlacedOnAnExecutorWhosePollsFailSaysSo(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if err := store.UpsertNode(ctx, Node{ID: "other", Name: "other", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertExecutor(ctx, Executor{ID: "other-exec", NodeID: "other", Kind: "local", Attributes: json.RawMessage(`{"environment":"wsl2"}`), Enabled: true}); err != nil {
		t.Fatal(err)
	}
	observeNodeResource(t, store, "other", "other-ram", "ram", "physical-memory", 64<<30, 40<<30)
	spec := schedulerExecutionSpec("elsewhere")
	spec.Exclusive, spec.Checkpointable, spec.Preemptible = []ExclusiveRequest{}, false, false
	spec.ExecutorSelector = json.RawMessage(`{"node":"other"}`)
	e, _, err := store.SubmitExecution(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	store.polls.record("other-exec", errors.New("duplicate key value violates unique constraint"))
	if r, err := store.ReserveNext(ctx, "executor"); err != nil || r != nil {
		t.Fatalf("reserved by the wrong executor: %+v %v", r, err)
	}
	if reason, detail := waitOf(t, store, e.ID); reason != "awaiting_executor" || !strings.Contains(detail, "its polls have failed since") || !strings.Contains(detail, "duplicate key") {
		t.Fatalf("wait %s %s", reason, detail)
	}
	store.polls.record("other-exec", nil)
	if note := store.polls.note("other-exec"); note != "" {
		t.Fatalf("note after a poll that worked: %q", note)
	}
}

func TestAnExecutorPlansAgainWithinTheThrottleOnlyWhenSomethingChanged(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	c.node("b", 0, 16000, 64, 500)
	c.ranHolding(planSpec("big", "p1", 0), 6*gib)
	c.store.SetPassThrottle(time.Minute)
	c.observe("a-ram", 64*gib, 2*gib)
	c.observe("b-ram", 64*gib, 2*gib)
	big := c.submit(planSpec("big", "p1", 0))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s", r.Execution.ClientRequestID)
	}
	c.observe("a-ram", 64*gib, 60*gib)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("planned again for an observation within the throttle: %s", r.Execution.ClientRequestID)
	}
	c.store.lastPass.Add(-int64(time.Minute))
	c.expectReserved("exec-a", big)
	small := c.submit(planSpec("small", "p2", 0))
	c.observe("b-ram", 64*gib, 60*gib)
	if r := c.reserve("exec-b"); r == nil || r.Execution.ID != small.ID {
		t.Fatalf("a new submission within the throttle: %+v", r)
	}
}

func TestTaskReconcilingRunsWithinTheThrottleOnlyAfterAnEvent(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	due := func() bool {
		t.Helper()
		run, err := store.tasksDue(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	if !due() || !due() {
		t.Fatal("skipped with no throttle")
	}
	store.SetPassThrottle(time.Minute)
	if !due() {
		t.Fatal("skipped its first run")
	}
	if due() {
		t.Fatal("ran again within the throttle with no event")
	}
	if _, err := store.testExec(`INSERT INTO coordination_events(event_type,aggregate_type,aggregate_id,payload_json,created_at) VALUES('test','test','x','{}',$1)`, now()); err != nil {
		t.Fatal(err)
	}
	if !due() {
		t.Fatal("skipped after an event")
	}
	if due() {
		t.Fatal("ran again for the same event")
	}
	store.lastTasks.Add(-int64(time.Minute))
	if !due() {
		t.Fatal("skipped after the throttle")
	}
}

func TestTheDaemonsConnectionsWaitForALockAndIdleInATransactionOnlySoLong(t *testing.T) {
	store := openCoordinationStore(t)
	for name, want := range map[string]string{"lock_timeout": "30s", "idle_in_transaction_session_timeout": "5min", "statement_timeout": "10min"} {
		var got string
		if err := store.db.QueryRow(`SELECT current_setting($1)`, name).Scan(&got); err != nil || got != want {
			t.Fatalf("%s = %q %v, want %s", name, got, err, want)
		}
	}
}

func TestWritersUnderTheDecisionLockUseTheirOwnPool(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	tx, err := store.beginWrite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if locked, plain := store.lockDB.Stats().InUse, store.db.Stats().InUse; locked != 1 || plain != 0 {
		t.Fatalf("connections in use: %d of the lock pool, %d of the other", locked, plain)
	}
	var one int
	if err := store.db.QueryRowContext(ctx, `SELECT 1`).Scan(&one); err != nil || one != 1 {
		t.Fatalf("a read beside a held decision lock: %d %v", one, err)
	}
}

func TestMigrationsRunWithoutTheConnectionsTimeLimits(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	conn, err := store.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	setting := func(q interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}, name string) string {
		t.Helper()
		var got string
		if err := q.QueryRowContext(ctx, `SELECT current_setting($1)`, name).Scan(&got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, dbtx.UnboundedLockStatement); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout"} {
		if got := setting(tx, name); got != "0" {
			t.Fatalf("%s in a migration: %s", name, got)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := setting(conn, "statement_timeout"); got != "10min" {
		t.Fatalf("statement_timeout after the migration: %s", got)
	}
}
