package executor

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestTheInitRecordsWhatWorkHoldsAndNeverStopsIt(t *testing.T) {
	cgroup := writeCgroup(t, map[string]string{"memory.stat": "anon 3000\nfile 99999\nshmem 500\n", "memory.swap.current": "600\n"})
	work := exec.Command("sleep", "60")
	work.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := work.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = work.Process.Kill(); _, _ = work.Process.Wait() }()
	base := t.TempDir()
	runDir := filepath.Join(base, "run")
	if err := os.Mkdir(runDir, 0o755); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	stop := make(chan struct{})
	left := make(chan struct{})
	go func() {
		watchRAM(cgroup, runDir, &logs, stop)
		close(left)
	}()
	time.Sleep(3 * ramWatchEvery)
	close(stop)
	<-left
	if ramMarked(runDir) || syscall.Kill(work.Process.Pid, 0) != nil {
		t.Fatalf("work stopped (marked %v): %q", ramMarked(runDir), logs.String())
	}
	if current, peak, ok := readRAMHeld(base); !ok || current != 4100 || peak != 4100 {
		t.Fatalf("held %d peak %d (%v), want 4100", current, peak, ok)
	}
}
