package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// An attempt's progress is kept over its run: its first report, then one
// every ProgressInterval while its count moves, one every
// ProgressIdleInterval while it does not, and every change of unit or total;
// an empty report is not kept. A heartbeat keeps it too.
func TestAnAttemptsProgressIsKeptOverItsRun(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	if _, _, err := store.SubmitExecution(ctx, schedulerExecutionSpec("progress")); err != nil {
		t.Fatal(err)
	}
	reservation, err := store.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := store.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	attempt := launch.Attempt.ID
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second) // before the heartbeat at the end
	report := func(offset time.Duration, body string) {
		t.Helper()
		tx, err := store.beginWrite(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err = recordProgressTx(ctx, tx, attempt, base.Add(offset).Format(time.RFC3339Nano), json.RawMessage(body)); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	report(0, `{}`)                                                       // empty: not kept
	report(1*time.Second, `{"unit":"compile","current":0}`)               // first: kept
	report(11*time.Second, `{"unit":"step","current":0,"total":1000}`)    // new phase: kept
	report(21*time.Second, `{"unit":"step","current":10,"total":1000}`)   // 10 s after: not
	report(41*time.Second, `{"unit":"step","current":120,"total":1000}`)  // 30 s after, moved: kept
	report(81*time.Second, `{"unit":"step","current":120,"total":1000}`)  // did not move: not
	report(341*time.Second, `{"unit":"step","current":120,"total":1000}`) // 5 min after: kept
	report(351*time.Second, `{"unit":"step","current":130,"total":2000}`) // total changed: kept
	report(352*time.Second, `{"unit":7,"current":"x","message":"odd"}`)   // other types: none of them, kept as said
	samples, err := store.AttemptProgress(ctx, attempt, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, s := range samples {
		at, _ := time.Parse(time.RFC3339Nano, s.ObservedAt)
		got = append(got, at.Sub(base).String())
	}
	want := []string{"1s", "11s", "41s", "5m41s", "5m51s", "5m52s"}
	if len(got) != len(want) {
		t.Fatalf("kept %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("kept %v, want %v", got, want)
		}
	}
	if s := samples[2]; s.Unit == nil || *s.Unit != "step" || *s.Current != 120 || *s.Total != 1000 || string(s.Progress) != `{"unit":"step","current":120,"total":1000}` {
		t.Fatalf("sample %+v", s)
	}
	if s := samples[5]; s.Unit != nil || s.Current != nil || s.Message == nil || *s.Message != "odd" {
		t.Fatalf("odd sample %+v", s)
	}
	if later, err := store.AttemptProgress(ctx, attempt, base.Add(5*time.Minute)); err != nil || len(later) != 3 {
		t.Fatalf("since 5m: %d %v", len(later), err)
	}
	if _, err := store.AttemptProgress(ctx, "att_none", time.Time{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an unknown attempt: %v", err)
	}
	// a heartbeat keeps its progress too
	if err := store.Heartbeat(ctx, attempt, launch.Lease.ID, launch.Lease.CoordinationEpoch, []byte(`{"unit":"eval","current":1}`)); err != nil {
		t.Fatal(err)
	}
	if all, _ := store.AttemptProgress(ctx, attempt, time.Time{}); len(all) != len(want)+1 || *all[len(all)-1].Unit != "eval" {
		t.Fatalf("after a heartbeat: %+v", all)
	}
	// a NUL in its text is no text to PostgreSQL: left out, the heartbeat taken
	if err := store.Heartbeat(ctx, attempt, launch.Lease.ID, launch.Lease.CoordinationEpoch, []byte(`{"unit":"eval-2","current":2,"message":"a\u0000b"}`)); err != nil {
		t.Fatalf("a NUL in a message: %v", err)
	}
	if all, _ := store.AttemptProgress(ctx, attempt, time.Time{}); *all[len(all)-1].Message != "ab" {
		t.Fatalf("the message kept: %q", *all[len(all)-1].Message)
	}
}
