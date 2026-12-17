package executor

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"

	"kairo/internal/store"
)

func TestAContainerProcessKilledByASignalIsRecordedWithIt(t *testing.T) {
	fake := &fakeReleases{}
	e := &Local{ID: "exec", Kind: "wslc", LogDir: t.TempDir(), Store: fake, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		FreeSpace: func(string) (int64, error) { return 1 << 40, nil }}
	segv := signalExit(syscall.Signal(11))
	for _, id := range []string{"att_1", "att_2", "att_3"} {
		runDir := filepath.Join(e.containerDir(id), "run")
		if err := os.MkdirAll(runDir, 0o700); err != nil {
			t.Fatal(err)
		}
		writeShimEnd(filepath.Join(runDir, "exit"), segv)
	}
	if end, ok := readExitRecord(filepath.Join(e.containerDir("att_1"), "run", "exit")); !ok || end != segv || end.ExitCode != 139 {
		t.Fatalf("the exit read back: %+v %v", end, ok)
	}
	markRAMExceeded(filepath.Join(e.containerDir("att_3"), "run"), "used more RAM than it declared")
	e.finishAttempt(AttemptRecord{AttemptID: "att_1", LeaseID: "lease_1", Epoch: 1}, 139, nil)
	e.finishAttempt(AttemptRecord{AttemptID: "att_2", LeaseID: "lease_2", Epoch: 1}, -1, nil)
	e.finishAttempt(AttemptRecord{AttemptID: "att_3", LeaseID: "lease_3", Epoch: 1}, 139, nil)
	want := []string{"att_1 139 " + segv.Signal, "att_2 -1 ", "att_3 139 " + store.RAMExceededSignal}
	if !slices.Equal(fake.terminals, want) {
		t.Fatalf("terminals %q, want %q", fake.terminals, want)
	}
	if runtime.GOOS != "windows" && segv.Signal != "SIGSEGV" {
		t.Fatalf("signal 11 named %q", segv.Signal)
	}
}

func TestTheShimRecordsAProcessKilledByASignal(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no signals on Windows")
	}
	exitFile := filepath.Join(t.TempDir(), "exit")
	code := shim([]string{"--exit", exitFile, "--", "/bin/sh", "sh", "-c", "kill -SEGV $$"}, strings.NewReader("g"))
	end, ok := readExitRecord(exitFile)
	if code != 139 || !ok || end.ExitCode != 139 || end.Signal != "SIGSEGV" {
		t.Fatalf("shim exit %d, exit file %+v %v", code, end, ok)
	}
}
