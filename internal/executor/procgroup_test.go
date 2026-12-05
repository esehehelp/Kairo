package executor

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestBoundCommandHelper(t *testing.T) {
	switch os.Getenv("KAIRO_BOUND_HELPER") {
	case "parent":
		child := exec.Command(os.Args[0], "-test.run=^TestBoundCommandHelper$")
		child.Env = append(os.Environ(), "KAIRO_BOUND_HELPER=child")
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			os.Exit(2)
		}
		os.Stdout.WriteString("started\n")
		time.Sleep(time.Minute)
		os.Exit(0)
	case "child":
		time.Sleep(time.Minute)
		os.Exit(0)
	}
}

func TestABoundCommandEndsWithItsChildrenAtItsDeadline(t *testing.T) {
	t.Setenv("KAIRO_BOUND_HELPER", "parent")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := boundCommand(ctx, os.Args[0], "-test.run=^TestBoundCommandHelper$")
	var out bytes.Buffer
	cmd.Stdout = &out
	at := time.Now()
	err := cmd.Run()
	if err == nil || ctx.Err() == nil {
		t.Fatalf("ended %v before its deadline: %q", err, out.String())
	}
	if took := time.Since(at); took > 2*time.Second+commandWaitDelay-time.Second {
		t.Fatalf("took %s: a child holding its output outlived it", took)
	}
	if !bytes.Contains(out.Bytes(), []byte("started")) {
		t.Fatalf("the helper did not start its child: %q", out.String())
	}
}
