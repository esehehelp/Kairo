package executor

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"kairo/internal/store"
)

func writeCgroup(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestTheRAMAContainerUsesIsItsAnonymousSharedAndSwappedMemory(t *testing.T) {
	stat := "anon 1000\nfile 900000\nkernel 50\nshmem 200\nfile_mapped 300\n"
	if used, err := cgroupRAM(writeCgroup(t, map[string]string{"memory.stat": stat, "memory.swap.current": "30\n"})); err != nil || used != 1230 {
		t.Fatalf("with swap: %d %v", used, err)
	}
	if used, err := cgroupRAM(writeCgroup(t, map[string]string{"memory.stat": stat})); err != nil || used != 1200 {
		t.Fatalf("without a swap file: %d %v", used, err)
	}
	if _, err := cgroupRAM(t.TempDir()); err == nil {
		t.Fatal("no memory.stat read as no RAM")
	}
	if got := ramMiB(3<<30 + 1); got != 3073 {
		t.Fatalf("MiB of 3 GiB and a byte: %d", got)
	}
}

func TestAnOOMKillIsTheContainersOwnOnlyWhenItReachedItsLimit(t *testing.T) {
	for events, want := range map[string]bool{
		"low 0\nhigh 0\nmax 12\noom 1\noom_kill 1\noom_group_kill 0\n":  true,
		"low 0\nhigh 0\nmax 12\noom 0\noom_kill 1\noom_group_kill 0\n":  false,
		"low 0\nhigh 0\nmax 948\noom 0\noom_kill 0\noom_group_kill 0\n": false,
	} {
		if got := cgroupOOMKilled(writeCgroup(t, map[string]string{"memory.events": events})); got != want {
			t.Errorf("%q: %v, want %v", events, got, want)
		}
	}
	if cgroupOOMKilled(t.TempDir()) {
		t.Fatal("no memory.events read as an OOM kill")
	}
}

func TestAnAttemptMarkedOverItsRAMEndsRAMExceeded(t *testing.T) {
	fake := &fakeReleases{}
	e := &Local{ID: "exec", Kind: "incus", LogDir: t.TempDir(), Store: fake, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		FreeSpace: func(string) (int64, error) { return 1 << 40, nil }}
	runDir := filepath.Join(e.containerDir("att_1"), "run")
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		t.Fatal(err)
	}
	markRAMExceeded(runDir, "used 5 GiB of RAM, more than the 4 GiB it declared: stopped")
	if !ramMarked(runDir) {
		t.Fatal("not marked")
	}
	if why, ok := readRAMExceeded(e.containerDir("att_1")); !ok || !strings.Contains(why, "more than the 4 GiB") {
		t.Fatalf("mark %q %v", why, ok)
	}
	e.finishAttempt(AttemptRecord{AttemptID: "att_1", LeaseID: "lease_1", Epoch: 1}, -1, nil)
	e.finishAttempt(AttemptRecord{AttemptID: "att_2", LeaseID: "lease_2", Epoch: 1}, 1, nil)
	want := []string{"att_1 -1 " + store.RAMExceededSignal, "att_2 1 "}
	if !slices.Equal(fake.terminals, want) {
		t.Fatalf("terminals %q, want %q", fake.terminals, want)
	}
}
