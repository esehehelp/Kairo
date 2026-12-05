package executor

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestTheInitStopsWorkThatGoesOverItsRAM(t *testing.T) {
	cgroup := writeCgroup(t, map[string]string{"memory.stat": "anon 3000\nfile 99999\nshmem 500\n", "memory.swap.current": "600\n"})
	runDir := t.TempDir()
	cmd := exec.Command("sleep", "60")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	done := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		watchRAM(cgroup, runDir, 4000, cmd.Process.Pid, &logs, done)
		close(watched)
	}()
	ended := make(chan error, 1)
	go func() { ended <- cmd.Wait() }()
	select {
	case err := <-ended:
		if st, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); !ok || st.Signal() != syscall.SIGKILL {
			t.Fatalf("ended %v (%v)", cmd.ProcessState, err)
		}
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("work over its RAM not stopped")
	}
	<-watched
	if !ramMarked(runDir) || !strings.Contains(logs.String(), "more than the") {
		t.Fatalf("not marked (%v) or said: %q", ramMarked(runDir), logs.String())
	}

	under := exec.Command("sleep", "60")
	under.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := under.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = under.Process.Kill(); _, _ = under.Process.Wait() }()
	base := t.TempDir()
	quiet := filepath.Join(base, "run")
	if err := os.Mkdir(quiet, 0o755); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	left := make(chan struct{})
	go func() {
		watchRAM(cgroup, quiet, 4100, under.Process.Pid, &logs, stop)
		close(left)
	}()
	time.Sleep(3 * ramWatchEvery)
	close(stop)
	<-left
	if ramMarked(quiet) || syscall.Kill(under.Process.Pid, 0) != nil {
		t.Fatal("work within its RAM stopped")
	}
	if current, peak, ok := readRAMHeld(base); !ok || current != 4100 || peak != 4100 {
		t.Fatalf("held %d peak %d (%v), want 4100", current, peak, ok)
	}
}
