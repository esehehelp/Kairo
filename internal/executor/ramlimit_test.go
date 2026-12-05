package executor

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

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

func TestAContainersRAMLimitLeavesRoomForFileCacheAboveWhatItDeclared(t *testing.T) {
	for declared, want := range map[int64]int64{
		256 << 20: 256<<20 + 1<<30,
		8 << 30:   10 << 30,
		64 << 30:  72 << 30,
	} {
		if got := ramCeiling(declared); got != want {
			t.Errorf("limit of %d: %d, want %d", declared, got, want)
		}
	}
}

func TestTheInitReadsItsOwnCgroup(t *testing.T) {
	for body, want := range map[string]string{
		"0::/\n":                       cgroupRoot,
		"12:pids:/x\n0::/init.scope\n": cgroupRoot + "/init.scope",
		"0::/a/../../b\n":              cgroupRoot + "/b",
		"1:name=systemd:/user.slice\n0::/lxc.payload": cgroupRoot + "/lxc.payload",
	} {
		if got, err := cgroupOf(body); err != nil || filepath.ToSlash(got) != want {
			t.Errorf("%q: %q %v, want %q", body, got, err, want)
		}
	}
	for _, body := range []string{"", "1:memory:/x\n", "0::relative\n"} {
		if got, err := cgroupOf(body); err == nil {
			t.Errorf("%q read as %q", body, got)
		}
	}
}

func TestAnOOMKillIsTheContainersOwnOnlyWhenItReachedItsLimit(t *testing.T) {
	for events, want := range map[string]bool{
		"low 0\nhigh 0\nmax 12\noom 1\noom_kill 1\noom_group_kill 0\n":  true,
		"low 0\nhigh 0\nmax 12\noom 0\noom_kill 1\noom_group_kill 0\n":  false,
		"low 0\nhigh 0\nmax 948\noom 0\noom_kill 0\noom_group_kill 0\n": false,
	} {
		if got := cgroupOOMKilled(writeCgroup(t, map[string]string{"memory.events": events}), oomCounts{}); got != want {
			t.Errorf("%q: %v, want %v", events, got, want)
		}
	}
	if cgroupOOMKilled(t.TempDir(), oomCounts{}) {
		t.Fatal("no memory.events read as an OOM kill")
	}
	earlier := writeCgroup(t, map[string]string{"memory.events": "max 3\noom 2\noom_kill 2\n"})
	before := cgroupOOMs(earlier)
	if before != (oomCounts{oom: 2, kills: 2}) || cgroupOOMKilled(earlier, before) {
		t.Fatalf("kills before the work started (%+v) read as its own", before)
	}
	if err := os.WriteFile(filepath.Join(earlier, "memory.events"), []byte("max 9\noom 3\noom_kill 3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if !cgroupOOMKilled(earlier, before) {
		t.Fatal("a kill after the work started not read")
	}
}

func TestTheRAMHeldAtAnOOMKillLeavesOutFileCache(t *testing.T) {
	base := t.TempDir()
	runDir := filepath.Join(base, "run")
	if err := os.Mkdir(runDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cgroup := writeCgroup(t, map[string]string{"memory.peak": "268435456\n", "memory.swap.peak": "1024\n"})
	heldAtOOM(cgroup, runDir)
	if _, _, ok := readRAMHeld(base); ok {
		t.Fatal("a peak with file cache in it written as held")
	}
	cgroup = writeCgroup(t, map[string]string{"memory.peak": "268435456\n", "memory.swap.peak": "1024\n",
		"memory.current": "100000000\n", "memory.stat": "anon 40000000\nfile 59000000\nshmem 1000000\nkernel 0\n"})
	heldAtOOM(cgroup, runDir)
	want := int64(268435456 - (100000000 - 41000000) + 1024)
	if current, peak, ok := readRAMHeld(base); !ok || current != 0 || peak != want {
		t.Fatalf("held at an OOM kill before any sample: %d %d %v, want peak %d", current, peak, ok, want)
	}
	writeRAMHeld(runDir, 5, 1<<30)
	heldAtOOM(cgroup, runDir)
	if _, peak, _ := readRAMHeld(base); peak != 1<<30 {
		t.Fatalf("a higher peak the init saw lowered to %d", peak)
	}
	if entries, err := os.ReadDir(runDir); err != nil || len(entries) != 1 {
		t.Fatalf("run dir after writes: %v %v", entries, err)
	}
}

type fakeUsage struct {
	fakeReleases
	usage map[string]store.AttemptUsage
}

func (f *fakeUsage) RecordAttemptUsage(_ context.Context, attemptID string, u store.AttemptUsage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.usage[attemptID] = u
	return nil
}

func TestTheRAMAnAttemptHeldIsReportedWhileItRunsAndAtItsExit(t *testing.T) {
	fake := &fakeUsage{usage: map[string]store.AttemptUsage{}}
	e := &Local{ID: "exec", Kind: "incus", LogDir: t.TempDir(), Store: fake, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		FreeSpace: func(string) (int64, error) { return 1 << 40, nil }}
	runDir := filepath.Join(e.containerDir("att_1"), "run")
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		t.Fatal(err)
	}
	e.trackUsage("att_1", 1, "")
	writeRAMHeld(runDir, 300, 700)
	ram := int64(5000)
	report, ok := e.account("att_1", usageSample{ram: &ram}, time.Now())
	if !ok || report.RAMHeldBytes == nil || *report.RAMHeldBytes != 300 || *report.RAMHeldPeakBytes != 700 || *report.RAMBytes != 5000 {
		t.Fatalf("report %+v", report)
	}
	for _, bad := range []string{"", "1", "a b", "5 3", "-1 4"} {
		if err := os.WriteFile(filepath.Join(runDir, ramHeldName), []byte(bad), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, ok := readRAMHeld(e.containerDir("att_1")); ok {
			t.Errorf("%q read as held RAM", bad)
		}
	}
	writeRAMHeld(runDir, 100, 900)
	e.finishAttempt(AttemptRecord{AttemptID: "att_1", LeaseID: "lease_1", Epoch: 1}, 0, nil)
	got := fake.usage["att_1"]
	if got.RAMHeldPeakBytes == nil || *got.RAMHeldPeakBytes != 900 || got.RAMBytes == nil || *got.RAMBytes != 5000 {
		t.Fatalf("at exit %+v", got)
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
