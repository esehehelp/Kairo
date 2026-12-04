package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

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
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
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
	report(0, `{}`)
	report(1*time.Second, `{"unit":"compile","current":0}`)
	report(11*time.Second, `{"unit":"step","current":0,"total":1000}`)
	report(21*time.Second, `{"unit":"step","current":10,"total":1000}`)
	report(41*time.Second, `{"unit":"step","current":120,"total":1000}`)
	report(81*time.Second, `{"unit":"step","current":120,"total":1000}`)
	report(341*time.Second, `{"unit":"step","current":120,"total":1000}`)
	report(351*time.Second, `{"unit":"step","current":130,"total":2000}`)
	report(352*time.Second, `{"unit":7,"current":"x","message":"odd"}`)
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
	if err := store.Heartbeat(ctx, attempt, launch.Lease.ID, launch.Lease.CoordinationEpoch, []byte(`{"unit":"eval","current":1}`)); err != nil {
		t.Fatal(err)
	}
	if all, _ := store.AttemptProgress(ctx, attempt, time.Time{}); len(all) != len(want)+1 || *all[len(all)-1].Unit != "eval" {
		t.Fatalf("after a heartbeat: %+v", all)
	}
	if err := store.Heartbeat(ctx, attempt, launch.Lease.ID, launch.Lease.CoordinationEpoch, []byte(`{"unit":"eval-2","current":2,"message":"a\u0000b"}`)); err != nil {
		t.Fatalf("a NUL in a message: %v", err)
	}
	if all, _ := store.AttemptProgress(ctx, attempt, time.Time{}); *all[len(all)-1].Message != "ab" {
		t.Fatalf("the message kept: %q", *all[len(all)-1].Message)
	}
}
