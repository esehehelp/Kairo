package store

import (
	"strings"
	"testing"
	"time"
)

func roomMadeForWaiter(t *testing.T) (*planCluster, ExecutionRequest) {
	t.Helper()
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ranHolding(persistent(planSpec("serve", "p1", 1)), 4*gib)
	c.ranHolding(planSpec("waiter", "p2", 1), 40*gib)
	c.ranHolding(planSpec("filler", "p3", 1), gib)
	c.submit(persistent(planSpec("serve", "p1", 1)))
	serve := c.start("exec-a")
	waiter := c.submit(planSpec("waiter", "p2", 1))
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 1 {
		t.Fatalf("room: %v %v", asked, err)
	}
	epoch := serve.Lease.CoordinationEpoch
	if err := c.store.MarkQuarantineTerminated(c.ctx, serve.Attempt.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.store.RecordTerminal(c.ctx, serve.Attempt.ID, serve.Lease.ID, epoch, 143, ""); err != nil {
		t.Fatal(err)
	}
	c.observe("gpu-GPU-a-0", 24*gib, 23*gib)
	if err := c.store.FinalizeQuiescence(c.ctx, serve.Attempt.ID, serve.Lease.ID, epoch); err != nil {
		t.Fatal(err)
	}
	c.observe("a-ram", 64*gib, 30*gib)
	return c, waiter
}

func TestTheRoomMadeForWaitingWorkIsHeldForItAgainstWorkBehindIt(t *testing.T) {
	c, waiter := roomMadeForWaiter(t)
	filler := c.submit(planSpec("filler", "p3", 1))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on the room made for the waiter", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiter.ID); !strings.Contains(w.Message, "the room made for it on a is held for it until") {
		t.Fatalf("waiter waits for %+v", w)
	}
	if _, err := c.store.testExec(`UPDATE yield_terminations SET requested_at=$1`, time.Now().UTC().Add(-roomMadeMax-time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", filler)
}

func TestTheRoomMadeForWaitingWorkIsHeldAgainstPersistentWorkPastTheGrace(t *testing.T) {
	c, waiter := roomMadeForWaiter(t)
	after := time.Now().UTC().Add(-roomGrace - time.Minute).Format(time.RFC3339Nano)
	if _, err := c.store.testExec(`UPDATE yield_terminations SET requested_at=$1`, after); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE attempts SET quiesced_at=$1 WHERE quiesced_at IS NOT NULL`, after); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.testExec(`UPDATE leases SET created_at=$1`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	other := c.submit(persistent(planSpec("other", "p5", 1)))
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s on the room made for the waiter", r.Execution.ClientRequestID)
	}
	if w := c.wait(waiter.ID); !strings.Contains(w.Message, "the room made for it on a is held for it until") {
		t.Fatalf("waiter waits for %+v", w)
	}
	if _, err := c.store.testExec(`UPDATE yield_terminations SET requested_at=$1`, time.Now().UTC().Add(-roomMadeMax-time.Minute).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", other)
}

func TestAKillWhoseRoomWorkAheadTookIsNotCountedForTheWaiter(t *testing.T) {
	c, waiter := roomMadeForWaiter(t)
	ahead := c.submit(planSpec("filler", "p3", 1))
	if _, err := c.store.testExec(`UPDATE execution_requests SET submitted_at=$1 WHERE id=$2`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), ahead.ID); err != nil {
		t.Fatal(err)
	}
	c.expectReserved("exec-a", ahead)
	if r := c.reserve("exec-a"); r != nil {
		t.Fatalf("reserved %s too", r.Execution.ClientRequestID)
	}
	tx, err := c.store.db.BeginTx(c.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	m, err := loadPlanModel(c.ctx, tx, c.store.policy, "")
	if err != nil {
		t.Fatal(err)
	}
	if k := m.roomKills[[2]string{waiter.ID, "a"}]; k.times != 0 {
		t.Fatalf("the kill whose room work ahead took still counts for the waiter: %+v", k)
	}
}

func TestNothingIsKilledForWaitingWorkWhileWorkAheadOfItWouldTakeTheRoom(t *testing.T) {
	c := newPlanCluster(t)
	c.node("a", 1, 16000, 64, 500)
	c.ranHolding(persistent(planSpec("serve", "p1", 1)), 4*gib)
	c.ranHolding(planSpec("waiter", "p2", 1), 40*gib)
	c.ranHolding(planSpec("ahead", "p4", 1), 40*gib)
	c.submit(persistent(planSpec("serve", "p1", 1)))
	c.start("exec-a")
	if _, err := c.store.testExec(`UPDATE leases SET created_at=$1`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	ahead := c.submit(planSpec("ahead", "p4", 1))
	c.submit(planSpec("waiter", "p2", 1))
	past, err := c.store.db.Query(`SELECT a.id,a.execution_id FROM attempts a JOIN execution_requests e ON e.id=a.execution_id WHERE e.client_request_id LIKE '%-before' ORDER BY a.id`)
	if err != nil {
		t.Fatal(err)
	}
	var kills [][2]string
	for past.Next() {
		var k [2]string
		if err := past.Scan(&k[0], &k[1]); err != nil {
			t.Fatal(err)
		}
		kills = append(kills, k)
	}
	past.Close()
	if len(kills) != 3 {
		t.Fatalf("past attempts %v", kills)
	}
	base := time.Now().UTC()
	for i, k := range kills {
		at := base.Add(-time.Duration(11+i) * time.Minute).Format(time.RFC3339Nano)
		if _, err := c.store.testExec(`INSERT INTO yield_terminations(attempt_id,execution_id,executor_id,node_id,reason,state,requested_at,terminated_at) VALUES($1,$2,'exec-a','a',$3,'terminated',$4,$4)`,
			k[0], k[1], roomFor+ahead.ID+" (p4/ahead)", at); err != nil {
			t.Fatal(err)
		}
	}
	if asked, err := c.store.EnsureRoom(c.ctx, "exec-a"); err != nil || len(asked) != 0 {
		var reasons []string
		rows, _ := c.store.db.Query(`SELECT reason FROM yield_terminations WHERE state='pending'`)
		for rows != nil && rows.Next() {
			var r string
			_ = rows.Scan(&r)
			reasons = append(reasons, r)
		}
		t.Fatalf("killed %v (%v) while work ahead of the waiter, paused from killing, would take the room: %v", asked, err, reasons)
	}
}
