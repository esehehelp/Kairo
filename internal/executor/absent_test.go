package executor

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sort"
	"testing"
	"time"

	"kairo/internal/processidentity"
)

type absentRuntime struct {
	fakeRuntime
	present  map[string]bool
	stuck    map[string]bool
	listFail bool
	hang     bool
}

func (r *absentRuntime) containers(ctx context.Context) ([]ociContainer, error) {
	if r.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if r.listFail {
		return nil, errors.New("incus list: exit status 1")
	}
	var out []ociContainer
	for id := range r.present {
		out = append(out, ociContainer{attempt: id, handle: "kairo-" + id})
	}
	return out, nil
}

func (r *absentRuntime) remove(_ context.Context, handle string) error {
	id := handle[len("kairo-"):]
	if r.stuck[id] {
		return errors.New("incus delete: exit status 1")
	}
	delete(r.present, id)
	return nil
}

func TestOnlyALostAttemptWhoseShimAndContainerAreGoneIsReportedAbsent(t *testing.T) {
	dir := t.TempDir()
	identity, err := processidentity.ForPID(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []AttemptRecord{
		{AttemptID: "alive", ExecutorID: "e", PID: os.Getpid(), Identity: identity},
		{AttemptID: "gone", ExecutorID: "e", PID: 0x7ffffff0, Identity: "gone"},
	} {
		if err := writeRecord(dir, r); err != nil {
			t.Fatal(err)
		}
	}
	adoptable, lost, _ := AdoptableAndLost(dir, map[string]bool{"e": true}, slog.Default())
	if len(adoptable) != 1 || adoptable[0].AttemptID != "alive" || len(lost) != 1 || lost[0].AttemptID != "gone" {
		t.Fatalf("adoptable %+v, lost %+v", adoptable, lost)
	}

	incus := &absentRuntime{present: map[string]bool{"att_a": true, "att_c": true, "att_other": true}, stuck: map[string]bool{"att_c": true}}
	wslc := &absentRuntime{listFail: true}
	old := runtimeFor
	runtimeFor = func(kind string) (ociRuntime, bool) {
		switch kind {
		case "incus":
			return incus, true
		case "wslc":
			return wslc, true
		}
		return nil, false
	}
	t.Cleanup(func() { runtimeFor = old })
	kinds := map[string]string{"lx": "incus", "win": "wslc", "proc": "process"}
	self, err := processidentity.ForPID(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	gone := []AttemptRecord{
		{AttemptID: "att_a", ExecutorID: "lx"},
		{AttemptID: "att_b", ExecutorID: "lx"},
		{AttemptID: "att_c", ExecutorID: "lx"},
		{AttemptID: "att_w", ExecutorID: "win"},
		{AttemptID: "att_p", ExecutorID: "proc"},
		{AttemptID: "att_q", ExecutorID: "proc", PID: os.Getpid(), Identity: self},
	}
	absent := ConfirmAbsent(context.Background(), kinds, gone, slog.Default())
	var got []string
	for _, a := range absent {
		got = append(got, a.ExecutorID+"/"+a.AttemptID)
	}
	sort.Strings(got)
	if len(got) != 3 || got[0] != "lx/att_a" || got[1] != "lx/att_b" || got[2] != "proc/att_p" {
		t.Fatalf("reported absent %v, want lx/att_a (its container removed), lx/att_b (none there) and proc/att_p (a host process gone), not proc/att_q (still running)", got)
	}
	if incus.present["att_a"] || !incus.present["att_other"] {
		t.Fatalf("containers left %v", incus.present)
	}
}

func TestAnEngineThatDoesNotAnswerDelaysRegistrationOnlyBriefly(t *testing.T) {
	hung := &absentRuntime{hang: true}
	old, wait := runtimeFor, absentConfirmTimeout
	runtimeFor = func(kind string) (ociRuntime, bool) { return hung, kind == "wslc" }
	absentConfirmTimeout = 100 * time.Millisecond
	t.Cleanup(func() { runtimeFor, absentConfirmTimeout = old, wait })
	at := time.Now()
	absent := ConfirmAbsent(context.Background(), map[string]string{"win": "wslc"}, []AttemptRecord{{AttemptID: "att_w", ExecutorID: "win"}}, slog.Default())
	if len(absent) != 0 || time.Since(at) > 5*time.Second {
		t.Fatalf("reported %v after %s", absent, time.Since(at))
	}
}
