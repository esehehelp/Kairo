package store

import (
	"context"
	"errors"
	"testing"
)

func TestARankNotYetLaunchedWhenItsGangFailsIsNotLaunchedAndEnds(t *testing.T) {
	store := openCoordinationStore(t)
	setupGangInventory(t, store)
	gangProject(t, store, false)
	ctx := context.Background()
	rb, err := store.ReserveNext(ctx, "exec-b")
	if err != nil || rb == nil || rb.Gang == nil {
		t.Fatalf("exec-b reservation: %+v %v", rb, err)
	}
	ra, err := store.ReserveNext(ctx, "exec-a")
	if err != nil || ra == nil || ra.Gang == nil {
		t.Fatalf("exec-a reservation: %+v %v", ra, err)
	}
	for _, r := range []*Reservation{ra, rb} {
		if err = store.MarkLeasePrepared(ctx, r.Lease.ID, r.Lease.CoordinationEpoch); err != nil {
			t.Fatal(err)
		}
	}
	launch, err := store.AuthorizeLaunch(ctx, ra)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 200, "launcher"); err != nil {
		t.Fatal(err)
	}
	finishGangRank(t, store, gangRankLaunch{"exec-a", launch}, 1)
	if err = store.ReconcileGangs(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = store.AuthorizeLaunch(ctx, rb); !errors.Is(err, ErrGangAborted) {
		t.Fatalf("rank 1 launched after rank 0 failed: %v", err)
	}
	if err = store.ReleaseReservation(ctx, rb.Lease.ID, rb.Lease.CoordinationEpoch, "gang aborted"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = store.ReconcileGangs(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var state string
	if err = store.db.QueryRow(`SELECT state FROM execution_requests WHERE id=$1`, rb.Execution.ID).Scan(&state); err != nil || state != "terminal" {
		t.Fatalf("rank 1, never launched, after its gang failed: %s %v", state, err)
	}
	if task := gangTaskState(t, store); task.State != "failed" {
		t.Fatalf("task: %s", task.State)
	}
}

func TestARankStoppedByAQuarantineStopsItsGangThoughItExitsZero(t *testing.T) {
	store := openCoordinationStore(t)
	setupGangInventory(t, store)
	gangProject(t, store, false)
	ctx := context.Background()
	rank0, rank1 := launchGang(t, store)
	if err := store.requestQuarantineTermination(ctx, rank1.launch.Attempt.ID, rank1.launch.Execution.ID, rank1.executor, "node-b"); err != nil {
		t.Fatal(err)
	}
	finishGangRank(t, store, rank1, 0)
	for range 2 {
		if err := store.ReconcileGangs(ctx); err != nil {
			t.Fatal(err)
		}
	}
	terms, err := store.ListQuarantineTerminations(ctx, "exec-a")
	if err != nil || len(terms) != 1 || terms[0].AttemptID != rank0.launch.Attempt.ID {
		t.Fatalf("rank 0 left running after rank 1 was stopped by a quarantine: %+v %v", terms, err)
	}
}

func checkpointCommands(t *testing.T, store *Store, r gangRankLaunch) []string {
	t.Helper()
	var out []string
	rows, err := store.db.Query(`SELECT id FROM commands WHERE attempt_id=$1 AND kind='checkpoint' ORDER BY created_at,id`, r.launch.Attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	return out
}

func TestEveryGangCheckpointRequestReachesEveryRankOnce(t *testing.T) {
	store := openCoordinationStore(t)
	setupGangInventory(t, store)
	gangProject(t, store, true)
	ctx := context.Background()
	rank0, rank1 := launchGang(t, store)
	reconcile := func() {
		t.Helper()
		for range 2 {
			if err := store.ReconcileGangs(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	for round, name := range []string{"step-100", "step-200"} {
		l := rank0.launch
		asked, err := store.RequestCheckpoint(ctx, l.Attempt.ID, l.Lease.ID, l.Lease.CoordinationEpoch, "after "+name)
		if err != nil {
			t.Fatal(err)
		}
		publishGangPart(t, store, rank0, 0, asked.ID, name)
		reconcile()
		got := checkpointCommands(t, store, rank1)
		if len(got) != round+1 {
			t.Fatalf("round %s, rank 0 done before the fan-out: rank 1 asked %d times, want %d", name, len(got), round+1)
		}
		publishGangPart(t, store, rank1, 1, got[round], name)
		reconcile()
		if n := len(checkpointCommands(t, store, rank1)); n != round+1 {
			t.Fatalf("round %s asked of rank 1 again once it published: %d", name, n)
		}
	}
	out, err := store.CheckpointTask(ctx, "gangs", "ddp", "tester")
	if err != nil || len(out.Commands) != 2 {
		t.Fatalf("an operator's checkpoint of the gang: %+v %v", out, err)
	}
	publishGangPart(t, store, rank0, 0, checkpointCommands(t, store, rank0)[2], "step-300")
	publishGangPart(t, store, rank1, 1, checkpointCommands(t, store, rank1)[2], "step-300")
	reconcile()
	if a, b := len(checkpointCommands(t, store, rank0)), len(checkpointCommands(t, store, rank1)); a != 3 || b != 3 {
		t.Fatalf("an operator's checkpoint of every rank asked again: rank 0 %d, rank 1 %d", a, b)
	}
}

func TestGangRanksEachAskingOnTheirOwnCheckpointOnceEach(t *testing.T) {
	store := openCoordinationStore(t)
	setupGangInventory(t, store)
	gangProject(t, store, true)
	ctx := context.Background()
	rank0, rank1 := launchGang(t, store)
	ask := func(r gangRankLaunch) string {
		t.Helper()
		l := r.launch
		asked, err := store.RequestCheckpoint(ctx, l.Attempt.ID, l.Lease.ID, l.Lease.CoordinationEpoch, "step-100")
		if err != nil {
			t.Fatal(err)
		}
		return asked.ID
	}
	c0, c1 := ask(rank0), ask(rank1)
	publishGangPart(t, store, rank0, 0, c0, "step-100")
	for range 2 {
		if err := store.ReconcileGangs(ctx); err != nil {
			t.Fatal(err)
		}
	}
	publishGangPart(t, store, rank1, 1, c1, "step-100")
	for range 2 {
		if err := store.ReconcileGangs(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if a, b := len(checkpointCommands(t, store, rank0)), len(checkpointCommands(t, store, rank1)); a != 1 || b != 1 {
		t.Fatalf("each rank asked on its own: rank 0 asked %d times, rank 1 %d", a, b)
	}
}
