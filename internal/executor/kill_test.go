package executor

import (
	"os/exec"
	"runtime"
	"testing"
	"time"

	"kairo/internal/processidentity"
)

func TestKillProcessTreeStopsDescendants(t *testing.T) {
	var cmd *exec.Cmd
	if runtime.GOOS == "windows" {
		cmd = exec.Command("cmd", "/c", "ping -n 60 127.0.0.1 >NUL")
	} else {
		cmd = exec.Command("sh", "-c", "sleep 60 & sleep 60; wait")
	}
	prepareProcessTree(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	identity, err := processidentity.ForPID(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	children := childPIDs(t, cmd.Process.Pid)
	if len(children) == 0 {
		t.Fatal("test process has no child")
	}
	if err = killProcessTree(cmd.Process.Pid); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("launcher still running")
	}
	if l, _ := processidentity.HostProcessLiveness(cmd.Process.Pid, identity); l == processidentity.LivenessAlive {
		t.Fatal("launcher alive after kill")
	}
	deadline := time.Now().Add(15 * time.Second)
	for _, pid := range children {
		for processAlive(pid) {
			if time.Now().After(deadline) {
				t.Fatalf("child %d survived", pid)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func TestKillProcessTreeOfAnEndedProcessIsNoFailure(t *testing.T) {
	var cmd *exec.Cmd
	if runtime.GOOS == "windows" {
		cmd = exec.Command("cmd", "/c", "exit")
	} else {
		cmd = exec.Command("true")
	}
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	if err := killProcessTree(cmd.Process.Pid); err != nil {
		t.Fatalf("a process that has already ended: %v", err)
	}
	if runtime.GOOS == "windows" {
		for _, pid := range []int{0, -1} {
			if err := killProcessTree(pid); err != nil {
				t.Fatalf("non-positive pid %d: %v", pid, err)
			}
		}
	}
}

func TestKillProcessTreeWhileChildrenComeAndGo(t *testing.T) {
	for i := 0; i < 10; i++ {
		cmd := churningTree()
		prepareProcessTree(cmd)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
		err := killProcessTree(cmd.Process.Pid)
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			t.Fatal("launcher still running")
		}
		if err != nil {
			t.Fatalf("round %d: %v", i, err)
		}
	}
}
