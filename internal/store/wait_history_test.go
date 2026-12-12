package store

import (
	"context"
	"database/sql"
	"testing"
	"time"
)

func TestTheReasonsAnExecutionWaitedForAreKeptWithHowLong(t *testing.T) {
	c := newPlanCluster(t)
	ctx := c.ctx
	first := c.submit(planSpec("first", "p1", 1))
	second := c.submit(planSpec("second", "p1", 0))
	save := func(waits map[string]planWait, complete bool) {
		t.Helper()
		tx, err := c.store.beginWrite(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := saveWaitsTx(ctx, tx, waits, complete); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	type row struct {
		reason, node string
		open         bool
	}
	history := func(executionID string) []row {
		t.Helper()
		var out []row
		err := eachRow(ctx, c.store.db, `SELECT reason_code,COALESCE(node_id,''),ended_at IS NULL FROM admission_wait_history WHERE execution_id=$1 ORDER BY id`, []any{executionID}, func(rows *sql.Rows) error {
			var r row
			if err := rows.Scan(&r.reason, &r.node, &r.open); err != nil {
				return err
			}
			out = append(out, r)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	save(map[string]planWait{first.ID: {reason: "gpu_leased", node: "a", message: "leased by x"}, second.ID: {reason: "insufficient_cpu", node: "a"}}, true)
	save(map[string]planWait{first.ID: {reason: "gpu_leased", node: "a", message: "leased by y"}, second.ID: {reason: "insufficient_cpu", node: "a"}}, true)
	if got := history(first.ID); len(got) != 1 || got[0] != (row{"gpu_leased", "a", true}) {
		t.Fatalf("the same reason told again: %+v", got)
	}
	if _, err := c.store.testExec(`UPDATE admission_waits SET updated_at='2000-01-01T00:00:00Z'`); err != nil {
		t.Fatal(err)
	}
	save(map[string]planWait{first.ID: {reason: "gpu_leased", node: "b"}, second.ID: {reason: "insufficient_ram", node: "a"}}, true)
	if got := history(first.ID); len(got) != 2 || got[0] != (row{"gpu_leased", "a", false}) || got[1] != (row{"gpu_leased", "b", true}) {
		t.Fatalf("another node: %+v", got)
	}
	if got := history(second.ID); len(got) != 2 || got[1] != (row{"insufficient_ram", "a", true}) {
		t.Fatalf("another reason: %+v", got)
	}
	save(map[string]planWait{first.ID: {reason: "gpu_leased", node: "b"}}, true)
	if got := history(second.ID); len(got) != 2 || got[1].open {
		t.Fatalf("a wait that ended: %+v", got)
	}

	now := time.Now().UTC()
	if _, err := c.store.testExec(`UPDATE admission_wait_history SET started_at=$1,ended_at=$2 WHERE execution_id=$3 AND reason_code='insufficient_cpu'`, now.Add(-3*time.Hour), now.Add(-time.Hour), second.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE admission_wait_history SET started_at=$1 WHERE execution_id=$2 AND ended_at IS NULL`, now.Add(-30*time.Minute), first.ID); err != nil {
		t.Fatal(err)
	}
	waits, err := c.store.WaitTimes(ctx, now.Add(-2*time.Hour), now)
	if err != nil {
		t.Fatal(err)
	}
	byReason := map[string]WaitTime{}
	for _, w := range waits {
		byReason[w.Reason+"@"+w.Node] = w
	}
	if w := byReason["insufficient_cpu@a"]; w.Seconds < 3599 || w.Seconds > 3601 || w.Executions != 1 || w.Project != "p1" || w.Queue != "q" {
		t.Fatalf("a wait cut at the span's start: %+v (all %+v)", w, waits)
	}
	if w := byReason["gpu_leased@b"]; w.Seconds < 1790 || w.Seconds > 1830 || w.Executions != 1 {
		t.Fatalf("a wait still open: %+v (all %+v)", w, waits)
	}
	if _, err := c.store.WaitTimes(ctx, now, now); err == nil {
		t.Fatal("an empty span")
	}

	if _, err := c.store.testExec(`UPDATE admission_wait_history SET ended_at=$1 WHERE execution_id=$2 AND reason_code='insufficient_cpu'`, now.Add(-100*time.Hour), second.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.PruneHistory(ctx, HistoryRetention); err != nil {
		t.Fatal(err)
	}
	if got := history(second.ID); len(got) != 1 || got[0].reason != "insufficient_ram" {
		t.Fatalf("after pruning: %+v", got)
	}
	if got := history(first.ID); len(got) != 2 {
		t.Fatalf("pruned what ended lately or is open: %+v", got)
	}
}

func TestAWaitEndsWhenItsExecutionIsReserved(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 0, 16000, 64, 500)
	execution := c.submit(planSpec("w", "p1", 0))
	tx, err := c.store.beginWrite(c.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := saveWaitsTx(c.ctx, tx, map[string]planWait{execution.ID: {reason: "insufficient_cpu", node: "a"}}, true); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	c.start("exec-a")
	var open int
	if err := c.store.db.QueryRowContext(c.ctx, `SELECT COUNT(*) FROM admission_wait_history WHERE execution_id=$1 AND ended_at IS NULL`, execution.ID).Scan(&open); err != nil || open != 0 {
		t.Fatalf("open waits of a reserved execution: %d %v", open, err)
	}
}

func TestTheWaitsOfAGangEndWhenItIsPlaced(t *testing.T) {
	store := openCoordinationStore(t)
	setupGangInventory(t, store)
	gangProject(t, store, false)
	ctx := context.Background()
	count := func(query string) (n int) {
		t.Helper()
		if err := store.db.QueryRowContext(ctx, query).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	tx, err := store.beginWrite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	waits := map[string]planWait{}
	if err := eachRow(ctx, tx, `SELECT id FROM execution_requests WHERE state='waiting'`, nil, func(rows *sql.Rows) error {
		var id string
		err := rows.Scan(&id)
		waits[id] = planWait{reason: "gpu_leased"}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := saveWaitsTx(ctx, tx, waits, true); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	const open, shown = `SELECT COUNT(*) FROM admission_wait_history WHERE ended_at IS NULL`, `SELECT COUNT(*) FROM admission_waits`
	if count(open) != 2 || count(shown) != 2 {
		t.Fatalf("%d waits open, %d shown, want both ranks'", count(open), count(shown))
	}
	if r, err := store.ReserveNext(ctx, "exec-b"); err != nil || r == nil || r.Gang == nil {
		t.Fatalf("gang not placed: %+v %v", r, err)
	}
	if count(open) != 0 || count(shown) != 0 {
		t.Fatalf("%d waits open, %d shown once the gang is placed", count(open), count(shown))
	}
}
