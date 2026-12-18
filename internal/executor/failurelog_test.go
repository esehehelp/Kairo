package executor

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestAFailureIsSaidAgainWhenItChangesAMinuteOnOrGoesOnTenMinutes(t *testing.T) {
	var f failureLog
	t0 := time.Unix(1000, 0)
	a, b := errors.New("connection refused"), errors.New("statement timeout")
	if !f.failed(t0, a) {
		t.Fatal("the first failure is not said")
	}
	if f.failed(t0.Add(time.Second), a) {
		t.Fatal("the same failure is said again")
	}
	if f.failed(t0.Add(30*time.Second), b) {
		t.Fatal("another failure within a minute of the last said is said")
	}
	if !f.failed(t0.Add(61*time.Second), b) {
		t.Fatal("another failure a minute on is not said")
	}
	if f.failed(t0.Add(61*time.Second+9*time.Minute), b) {
		t.Fatal("the same failure is said again within ten minutes")
	}
	if !f.failed(t0.Add(61*time.Second+10*time.Minute), b) {
		t.Fatal("a failure that goes on is not said again ten minutes on")
	}
	if got := f.failedFor(t0.Add(61*time.Second + 10*time.Minute)); got != "11m1s" {
		t.Fatalf("failed for %s, want 11m1s", got)
	}
	if took, was := f.recovered(t0.Add(2 * time.Hour)); !was || took != 2*time.Hour {
		t.Fatalf("recovered after %s (%v), want 2h", took, was)
	}
	if _, was := f.recovered(t0.Add(3 * time.Hour)); was {
		t.Fatal("recovered twice")
	}
	if !f.failed(t0.Add(4*time.Hour), a) {
		t.Fatal("a failure after the recovery is not said")
	}
}

func TestTicksThatFailWhileTheDaemonIsAwayAreSaidOnceAndTheirEndToo(t *testing.T) {
	var out bytes.Buffer
	e := &Local{ID: "p14s-ctr", Logger: slog.New(slog.NewTextHandler(&out, nil))}
	refused := errors.New(`Post "https://10.200.0.4:7474/api/agent/reserve-next": dial tcp 10.200.0.4:7474: connect: connection refused`)
	said := func(message string) int { return strings.Count(out.String(), "msg=\""+message+"\"") }
	for range 21 {
		e.stepEnded(&e.quiescenceFailure, "quiescence candidates not listed", refused)
		e.stepEnded(&e.quarantineFailure, "quarantine terminations not carried out", refused)
		e.tickEnded(refused)
	}
	for _, message := range []string{"quiescence candidates not listed", "quarantine terminations not carried out", "executor tick failed"} {
		if n := said(message); n != 1 {
			t.Fatalf("%q said %d times in 21 ticks, want once:\n%s", message, n, out.String())
		}
	}
	e.stepEnded(&e.quiescenceFailure, "quiescence candidates not listed", nil)
	e.tickEnded(nil)
	e.tickEnded(nil)
	if n := said("executor ticks again"); n != 1 {
		t.Fatalf("the end of the failures said %d times, want once:\n%s", n, out.String())
	}
	e.stepEnded(&e.quiescenceFailure, "quiescence candidates not listed", refused)
	e.tickEnded(refused)
	if said("quiescence candidates not listed") != 2 || said("executor tick failed") != 2 {
		t.Fatalf("failures after the recovery are not said:\n%s", out.String())
	}
	if said("quarantine terminations not carried out") != 1 {
		t.Fatalf("a step that has not recovered is said again:\n%s", out.String())
	}
}
