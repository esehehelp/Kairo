package executor

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

const (
	groupKillTimeout = 10 * time.Second
	commandWaitDelay = 5 * time.Second
)

func boundCommand(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	ownProcessGroup(cmd)
	cmd.Cancel = func() error { return killGroup(cmd) }
	cmd.WaitDelay = commandWaitDelay
	return cmd
}

func withDefaultTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}

const (
	wslcCallTimeout      = 10 * time.Minute
	wslcPullTimeout      = time.Hour
	incusCallTimeout     = 10 * time.Minute
	incusInitTimeout     = time.Hour
	imageCacheSetTimeout = time.Minute
	instanceUnreadLimit  = 1800
)

func commandError(name string, err error, out []byte) error {
	return fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(string(out)))
}
