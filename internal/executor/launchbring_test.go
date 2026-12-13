package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

type bringStore struct {
	*fakeReleases
	sources   *fakeSources
	gate      chan struct{}
	fetchErr  error
	panics    bool
	launch    *store.Launch
	authErr   error
	asked     int
	activated []string
	forced    []store.ForceStopOrder
	acked     []string
}

func (b *bringStore) FetchSource(ctx context.Context, id, file string, w io.Writer) error {
	select {
	case <-b.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	if b.panics {
		panic("fetch failed in an unforeseen way")
	}
	if b.fetchErr != nil {
		return b.fetchErr
	}
	return b.sources.FetchSource(ctx, id, file, w)
}

func (b *bringStore) RecordEngineHealth(context.Context, string, string) error { return nil }

func (b *bringStore) AuthorizeLaunch(context.Context, *store.Reservation) (*store.Launch, error) {
	b.asked++
	if b.authErr != nil {
		return nil, b.authErr
	}
	again := *b.launch
	again.AuthorizationToken = "reissued"
	return &again, nil
}

func (b *bringStore) ActivateLaunch(_ context.Context, attemptID, _ string, _ int64, token string, _ int, _ string) error {
	b.activated = append(b.activated, attemptID+" "+token)
	return fmt.Errorf("%w: enough for the test", store.ErrLaunchRevoked)
}

func (b *bringStore) ForceStopOrders(context.Context, string) ([]store.ForceStopOrder, error) {
	return b.forced, nil
}

func (b *bringStore) RecordAttemptScratch(context.Context, store.AttemptScratch) error { return nil }

func (b *bringStore) RecordRunOutput(context.Context, store.RunOutput) error { return nil }

func TestALaunchWaitsForItsCodeSnapshotBesideTheTick(t *testing.T) {
	for _, c := range []struct {
		name      string
		authErr   error
		fetchErr  error
		panics    bool
		forceStop bool
		revoked   bool
		activated string
		counted   int
	}{
		{name: "goes on with a fresh authorization", activated: "att reissued"},
		{name: "withdrawn meanwhile", authErr: store.ErrExecutionStarted},
		{name: "gate closed meanwhile", authErr: store.ErrGateClosed},
		{name: "stopped meanwhile", forceStop: true},
		{name: "not brought", fetchErr: store.ErrNotFound, counted: 1},
		{name: "panicked while brought", panics: true, counted: 1},
		{name: "lease revoked meanwhile", revoked: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			src, sources, _, executor := snapshotFixture(t, map[string]string{"src/a.py": "print('a')\n"})
			var logs bytes.Buffer
			e := executor(&logs)
			e.FreeSpace = func(string) (int64, error) { return 1 << 40, nil }
			launch := &store.Launch{
				Execution: store.ExecutionRequest{ID: "exe"},
				Attempt:   store.Attempt{ID: "att"},
				Lease:     store.Lease{ID: "lea", CoordinationEpoch: 1},
				Argv:      []string{os.Args[0], helperTree},
				CWD:       t.TempDir(),
				Source:    src,
			}
			fake := &bringStore{sources: sources, fakeReleases: &fakeReleases{unlaunched: []store.UnlaunchedLease{{Lease: launch.Lease, AttemptID: "att"}}},
				gate: make(chan struct{}), launch: launch, authErr: c.authErr, fetchErr: c.fetchErr, panics: c.panics}
			e.Store = fake
			e.launchOnceBrought(ctx, &store.Reservation{Lease: launch.Lease}, launch)
			e.launchBrought(ctx)
			e.sweepUnlaunched(ctx)
			if got := fake.released(); len(got) != 0 || fake.asked != 0 || len(fake.activated) != 0 {
				t.Fatalf("while its snapshot is brought: released %v, authorized %d times, activated %v", got, fake.asked, fake.activated)
			}
			switch {
			case c.forceStop:
				fake.forced = []store.ForceStopOrder{{AttemptID: "att", ExecutionID: "exe", State: "held"}}
				e.carryOutForceStops(ctx)
			case c.revoked:
				fake.mu.Lock()
				fake.unlaunched[0].Lease.State = "revocation_requested"
				fake.mu.Unlock()
				e.lastUnlaunchedSweep = time.Time{}
				e.sweepUnlaunched(ctx)
			default:
				close(fake.gate)
			}
			deadline := time.Now().Add(20 * time.Second)
			for {
				e.launchBrought(ctx)
				e.mu.Lock()
				left := len(e.bringing)
				e.mu.Unlock()
				if left == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("never ended:\n%s", logs.String())
				}
				time.Sleep(10 * time.Millisecond)
			}
			if got := strings.Join(fake.activated, ","); got != c.activated {
				t.Fatalf("activated %q, want %q\n%s", got, c.activated, logs.String())
			}
			if e.launchFailures != c.counted {
				t.Fatalf("%d launch failures counted, want %d", e.launchFailures, c.counted)
			}
			if got := len(fake.released()) + len(e.pendingCleanups); got != 1 {
				t.Fatalf("%d reservations given back\n%s", got, logs.String())
			}
			if c.fetchErr == nil && !c.panics && !c.forceStop && !c.revoked && !e.storeWork().sourceHere(src, "") {
				t.Fatal("the snapshot is not there")
			}
		})
	}
}

func TestALaunchWhoseCodeSnapshotIsHereStartsAtOnce(t *testing.T) {
	src, sources, _, executor := snapshotFixture(t, map[string]string{"src/a.py": "print('a')\n"})
	var logs bytes.Buffer
	e := executor(&logs)
	e.FreeSpace = func(string) (int64, error) { return 1 << 40, nil }
	if _, err := e.storeWork().ensureSource(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	fake := &bringStore{sources: sources, fakeReleases: &fakeReleases{}}
	e.Store = fake
	launch := &store.Launch{Attempt: store.Attempt{ID: "att"}, Lease: store.Lease{ID: "lea", CoordinationEpoch: 1}, AuthorizationToken: "first",
		Argv: []string{os.Args[0], helperTree}, CWD: t.TempDir(), Source: src}
	e.launchOnceBrought(context.Background(), &store.Reservation{Lease: launch.Lease}, launch)
	if len(e.bringing) != 0 || fake.asked != 0 || len(fake.activated) != 1 || fake.activated[0] != "att first" {
		t.Fatalf("bringing %d, authorized again %d times, activated %v", len(e.bringing), fake.asked, fake.activated)
	}
}

func TestALaunchWhoseCodeSnapshotLostAFileWaitsForItBesideTheTick(t *testing.T) {
	ctx := context.Background()
	src, sources, root, executor := snapshotFixture(t, map[string]string{"src/a.py": "print('a')\n", "src/b.py": "print('b')\n"})
	var logs bytes.Buffer
	e := executor(&logs)
	e.FreeSpace = func(string) (int64, error) { return 1 << 40, nil }
	final, err := e.storeWork().ensureSource(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	lost := filepath.Join(final, "src", "b.py")
	if err := os.Chmod(filepath.Dir(lost), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(lost, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(lost); err != nil {
		t.Fatal(err)
	}
	launch := &store.Launch{Attempt: store.Attempt{ID: "att"}, Lease: store.Lease{ID: "lea", CoordinationEpoch: 1}, AuthorizationToken: "first",
		Argv: []string{os.Args[0], helperTree}, CWD: t.TempDir(), Source: src}
	fake := &bringStore{sources: sources, fakeReleases: &fakeReleases{}, gate: make(chan struct{}), launch: launch}
	e.Store = fake
	e.launchOnceBrought(ctx, &store.Reservation{Lease: launch.Lease}, launch)
	e.mu.Lock()
	bringing := len(e.bringing)
	e.mu.Unlock()
	if bringing != 1 || len(fake.activated) != 0 {
		t.Fatalf("a snapshot with a file lost launched at once (unpacked again on the tick): bringing %d, activated %v", bringing, fake.activated)
	}
	close(fake.gate)
	deadline := time.Now().Add(20 * time.Second)
	for {
		e.launchBrought(ctx)
		e.mu.Lock()
		left := len(e.bringing)
		e.mu.Unlock()
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never ended:\n%s", logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := strings.Join(fake.activated, ","); got != "att reissued" {
		t.Fatalf("activated %q\n%s", got, logs.String())
	}
	if _, err := os.Stat(filepath.Join(root, sourcesDirName, src.ID, "src", "b.py")); err != nil {
		t.Fatalf("the lost file not brought back: %v", err)
	}
}

func TestAFetchWaitingForAnotherOfTheSameSnapshotEndsWhenCancelled(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sources", "src_x")
	unlock, err := lockSourceDir(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() {
		_, err := lockSourceDir(ctx, path)
		ended <- err
	}()
	cancel()
	select {
	case err := <-ended:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a cancelled wait for the snapshot's lock did not end")
	}
	unlock()
	again, err := lockSourceDir(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	again()
}
