package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWSLCRunsTheInitAsRoot(t *testing.T) {
	spec := containerSpec{Instance: "kairo-att-0123", AttemptID: "att_0123", Image: "docker.io/library/python@sha256:abc",
		GPUs: []string{"GPU-1"}, RAMBytes: 3<<30 + 1, Mounts: []containerMount{{Source: `C:\k\run`, Path: "/kairo/run"}, {Source: `C:\k\src`, Path: "/kairo/src", ReadOnly: true}}}
	want := []string{"run", "--name", "kairo-att-0123", "--user", "0:0", "--entrypoint", "/kairo/bin/kairo",
		"--label", "kairo.attempt=att_0123", "--stop-signal", "SIGTERM", "--stop-timeout", "30", "--shm-size", "16g", "--pull", "never",
		"--gpus", "all", "--memory", "4097M", "--volume", `C:\k\run:/kairo/run`, "--volume", `C:\k\src:/kairo/src:ro`,
		"docker.io/library/python@sha256:abc", containerInitArg, containerSpecIn}
	if got := wslcRunArgs(spec); !reflect.DeepEqual(got, want) {
		t.Fatalf("wslc run %q\nwant %q", got, want)
	}
	if id, ok := attemptOfInstance(containerInstance("att_0123abcd")); !ok || id != "att_0123abcd" {
		t.Fatalf("attempt of %s: %s %v", containerInstance("att_0123abcd"), id, ok)
	}
	for _, other := range []string{"kokoro-verify", "kairo-att-", "kairo-att-a-b"} {
		if _, ok := attemptOfInstance(other); ok {
			t.Fatalf("%s taken as an attempt's", other)
		}
	}
}

func TestAWSLCContainerLeasesAllOfTheHostsGPUs(t *testing.T) {
	saved := wslcGPUs
	defer func() { wslcGPUs = saved }()
	ctx := context.Background()
	wslcGPUs = func(context.Context) (int, error) { return 2, nil }
	if err := wslcGPUsWhole(ctx, nil); err != nil {
		t.Fatalf("no GPU leased: %v", err)
	}
	if err := wslcGPUsWhole(ctx, []string{"GPU-a"}); err == nil {
		t.Fatal("one of two GPUs leased, started")
	}
	if err := wslcGPUsWhole(ctx, []string{"GPU-a", "GPU-b"}); err != nil {
		t.Fatalf("both leased: %v", err)
	}
	wslcGPUs = func(context.Context) (int, error) { return 0, errors.New("no nvidia-smi") }
	if err := wslcGPUsWhole(ctx, []string{"GPU-a"}); err == nil {
		t.Fatal("GPUs not counted, started")
	}
	for state, alive := range map[string]bool{"running": true, "paused": true, "restarting": true, "removing": true, "exited": false, "created": false, "dead": false} {
		if wslcAlive(state) != alive {
			t.Fatalf("%s: alive %v", state, !alive)
		}
	}
}

func TestAContainerOfAnotherInstallationIsNoneOfThisAgents(t *testing.T) {
	defer func(p string) { ContainerPrefix = p }(ContainerPrefix)
	production := containerInstance("att_0123abcd")
	ContainerPrefix = "kairo-t-"
	if err := ValidContainerPrefix(ContainerPrefix); err != nil {
		t.Fatal(err)
	}
	test := containerInstance("att_0123abcd")
	if test != "kairo-t-att-0123abcd" {
		t.Fatalf("named %s", test)
	}
	if id, ok := attemptOfInstance(test); !ok || id != "att_0123abcd" {
		t.Fatalf("its own: %q %v", id, ok)
	}
	if _, ok := attemptOfInstance(production); ok {
		t.Fatalf("%s taken for this installation's", production)
	}
	for _, bad := range []string{"", "Kairo-", "kairo", "-kairo-", "kairo_t-"} {
		if ValidContainerPrefix(bad) == nil {
			t.Fatalf("prefix %q accepted", bad)
		}
	}
}

type fakeWSLC struct {
	mu      sync.Mutex
	runs    int
	lists   int
	start   func(ctx context.Context, try int) error
	pull    func(ctx context.Context) error
	listing func() (string, error)
}

func (f *fakeWSLC) install(t *testing.T) {
	t.Helper()
	command, start := wslcCommand, wslcStart
	runPause, listPause, exitWait := wslcRunPause, wslcListPause, wslcExitWait
	watchEvery, watchCall, wedgedAfter := wslcWatchEvery, wslcWatchCall, wslcWedgedAfter
	t.Cleanup(func() {
		wslcCommand, wslcStart = command, start
		wslcRunPause, wslcListPause, wslcExitWait = runPause, listPause, exitWait
		wslcWatchEvery, wslcWatchCall, wslcWedgedAfter = watchEvery, watchCall, wedgedAfter
	})
	wslcRunPause, wslcListPause, wslcExitWait = time.Millisecond, time.Millisecond, 5*time.Second
	wslcWatchEvery, wslcWatchCall, wslcWedgedAfter = 10*time.Millisecond, time.Second, 100*time.Millisecond
	wslcCommand = func(ctx context.Context, args ...string) ([]byte, error) {
		switch args[0] {
		case "pull":
			if f.pull != nil {
				return nil, f.pull(ctx)
			}
			return nil, nil
		case "list":
			f.mu.Lock()
			f.lists++
			f.mu.Unlock()
			out, err := f.listing()
			return []byte(out), err
		}
		return nil, nil
	}
	wslcStart = func(ctx context.Context, _ []string, stderr io.Writer) error {
		f.mu.Lock()
		f.runs++
		try := f.runs
		f.mu.Unlock()
		fmt.Fprintf(stderr, "try %d said why\n", try)
		return f.start(ctx, try)
	}
}

func began(t *testing.T, runDir string) {
	t.Helper()
	if err := writeRunFile(runDir, initBeganName, nil); err != nil {
		t.Fatal(err)
	}
}

func TestAWSLCRunThatNeverStartedItsContainerIsNotStarted(t *testing.T) {
	failed := errors.New("exit status 1")
	for name, listing := range map[string]string{
		"no container":   `{"Names":"other","State":"running"}`,
		"a created one":  `{"Names":"kairo-att-0123","State":"created"}`,
		"nothing listed": "",
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeWSLC{start: func(context.Context, int) error { return failed }, listing: func() (string, error) { return listing, nil }}
			f.install(t)
			spec := containerSpec{Instance: "kairo-att-0123", AttemptID: "att_0123", Image: "img", RunDir: t.TempDir()}
			handle, exit, err := wslcRuntime{}.run(context.Background(), spec, t.Logf, func(string) bool { return true })
			if exit != shimNotStarted || !errors.Is(err, failed) || !strings.Contains(err.Error(), "try 3 said why") || handle != spec.Instance {
				t.Fatalf("%s %d %v", handle, exit, err)
			}
			if f.runs != wslcRunTries {
				t.Fatalf("%d runs, want %d", f.runs, wslcRunTries)
			}
		})
	}
}

func TestAWSLCContainerThatRanIsNotTakenAsNotStarted(t *testing.T) {
	failed := errors.New("exit status 3")
	runDir := t.TempDir()
	f := &fakeWSLC{start: func(context.Context, int) error {
		began(t, runDir)
		writeShimExit(filepath.Join(runDir, "exit"), 3)
		return failed
	}, listing: func() (string, error) { return `{"Names":"kairo-att-0123","State":"exited"}`, nil }}
	f.install(t)
	spec := containerSpec{Instance: "kairo-att-0123", AttemptID: "att_0123", Image: "img", RunDir: runDir}
	if _, exit, err := (wslcRuntime{}).run(context.Background(), spec, t.Logf, func(string) bool { return true }); exit != 3 || err != nil || f.runs != 1 {
		t.Fatalf("exit %d %v after %d runs", exit, err, f.runs)
	}

	again := t.TempDir()
	g := &fakeWSLC{start: func(_ context.Context, try int) error {
		if try == 1 {
			return failed
		}
		began(t, again)
		writeShimExit(filepath.Join(again, "exit"), 0)
		return nil
	}, listing: func() (string, error) { return "", nil }}
	g.install(t)
	spec.RunDir = again
	if _, exit, err := (wslcRuntime{}).run(context.Background(), spec, t.Logf, func(string) bool { return true }); exit != 0 || err != nil || g.runs != 2 {
		t.Fatalf("exit %d %v after %d runs", exit, err, g.runs)
	}
}

func TestAWSLCListThatFailsIsNotTakenAsARunningContainer(t *testing.T) {
	runDir := t.TempDir()
	f := &fakeWSLC{start: func(context.Context, int) error {
		began(t, runDir)
		return errors.New("exit status 1")
	}, listing: func() (string, error) { return "", errors.New("the session is gone") }}
	f.install(t)
	wslcWedgedAfter = time.Hour
	spec := containerSpec{Instance: "kairo-att-0123", AttemptID: "att_0123", Image: "img", RunDir: runDir}
	at := time.Now()
	_, exit, err := wslcRuntime{}.run(context.Background(), spec, t.Logf, func(string) bool { return true })
	if exit != -1 || err != nil || time.Since(at) > 3*time.Second {
		t.Fatalf("exit %d %v after %s", exit, err, time.Since(at))
	}
	if f.runs != 1 {
		t.Fatalf("%d runs of a container that began", f.runs)
	}
}

func TestAWSLCCallThatDoesNotReturnOnAWedgedSessionIsStopped(t *testing.T) {
	hang := func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	wedged := func() (string, error) { return "", errors.New("wslc list: exit status 1") }
	spec := containerSpec{Instance: "kairo-att-0123", AttemptID: "att_0123", Image: "img"}

	p := &fakeWSLC{pull: hang, start: func(context.Context, int) error { return nil }, listing: wedged}
	p.install(t)
	spec.RunDir = t.TempDir()
	if _, exit, err := (wslcRuntime{}).run(context.Background(), spec, t.Logf, func(string) bool { return true }); exit != shimNotStarted || !errors.Is(err, errWSLCWedged) || p.runs != 0 {
		t.Fatalf("pull: exit %d %v after %d runs", exit, err, p.runs)
	}

	f := &fakeWSLC{start: func(ctx context.Context, _ int) error { return hang(ctx) }, listing: wedged}
	f.install(t)
	spec.RunDir = t.TempDir()
	if _, exit, err := (wslcRuntime{}).run(context.Background(), spec, t.Logf, func(string) bool { return true }); exit != shimNotStarted || !errors.Is(err, errWSLCWedged) || f.runs != 1 {
		t.Fatalf("run before the init began: exit %d %v after %d runs", exit, err, f.runs)
	}

	runDir := t.TempDir()
	g := &fakeWSLC{start: func(ctx context.Context, _ int) error {
		began(t, runDir)
		return hang(ctx)
	}, listing: wedged}
	g.install(t)
	spec.RunDir = runDir
	if _, exit, err := (wslcRuntime{}).run(context.Background(), spec, t.Logf, func(string) bool { return true }); exit != -1 || !errors.Is(err, errWSLCWedged) || g.runs != 1 {
		t.Fatalf("run after the init began: exit %d %v after %d runs", exit, err, g.runs)
	}

	var listed atomic.Int32
	h := &fakeWSLC{start: func(ctx context.Context, _ int) error {
		began(t, runDir)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
			writeShimExit(filepath.Join(runDir, "exit"), 0)
			return nil
		}
	}, listing: func() (string, error) {
		n := listed.Add(1)
		if n%2 == 0 {
			return "", errors.New("slow")
		}
		return "", nil
	}}
	h.install(t)
	runDir = t.TempDir()
	spec.RunDir = runDir
	if _, exit, err := (wslcRuntime{}).run(context.Background(), spec, t.Logf, func(string) bool { return true }); exit != 0 || err != nil {
		t.Fatalf("a session that answers now and then: exit %d %v", exit, err)
	}
}
