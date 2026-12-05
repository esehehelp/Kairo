package provider

import (
	"context"
	"fmt"
	"os/exec"
	"time"
)

const (
	diskCommandTimeout = 30 * time.Second
	commandWaitDelay   = 5 * time.Second
)

func commandOutput(ctx context.Context, name string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, diskCommandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.WaitDelay = commandWaitDelay
	out, err := cmd.Output()
	if err != nil && ctx.Err() != nil {
		return out, fmt.Errorf("%s did not finish: %w", name, ctx.Err())
	}
	return out, err
}
