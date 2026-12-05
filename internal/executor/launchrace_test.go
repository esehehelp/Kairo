package executor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

func TestAnAttemptBeingLaunchedRunsHereAndAFailedLaunchLeavesNothingHeld(t *testing.T) {
	e := NewLocal("exec", &fakeReleases{}, t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	e.beginLaunch("att_1")
	e.useCache("proj", "att_1")
	if !e.attemptRunsHere("att_1") || e.engineIdle() {
		t.Fatal("an attempt being launched not taken as running here (its container could be swept, its engine made again)")
	}
	e.endFailedLaunch("att_1")
	if e.attemptRunsHere("att_1") || !e.engineIdle() || e.projectRunsHere("proj") {
		t.Fatalf("a failed launch left the attempt running or its cache in use: %v %v %v", e.attemptRunsHere("att_1"), e.engineIdle(), e.projectRunsHere("proj"))
	}
	e.mu.Lock()
	e.running["att_2"] = 42
	e.mu.Unlock()
	e.beginLaunch("att_2")
	e.endFailedLaunch("att_2")
	if !e.attemptRunsHere("att_2") {
		t.Fatal("a launch failing after its shim started dropped it")
	}
}

type stuckTerminal struct {
	fakeReleases
	mu    sync.Mutex
	tries int
}

func (f *stuckTerminal) RecordTerminal(context.Context, string, string, int64, int, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tries++
	return errors.New("daemon refused: 500")
}

func TestAnAttemptWhoseExitIsNotRecordedNoLongerRunsHere(t *testing.T) {
	st := &stuckTerminal{}
	e := NewLocal("exec", st, t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	e.mu.Lock()
	e.running["att_1"] = 7
	e.mu.Unlock()
	go e.finishAttempt(AttemptRecord{AttemptID: "att_1", LeaseID: "lease_1", Epoch: 1}, 0, nil)
	deadline := time.Now().Add(10 * time.Second)
	for {
		st.mu.Lock()
		tries := st.tries
		st.mu.Unlock()
		if tries > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("exit never tried")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if e.attemptRunsHere("att_1") || !e.engineIdle() {
		t.Fatal("an exited attempt whose exit is being retried still taken as running")
	}
}
