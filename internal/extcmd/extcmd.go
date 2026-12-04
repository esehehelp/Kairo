package extcmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strings"
	"time"
)

const slowCommand = 2 * time.Second

const waitDelay = 5 * time.Second

func Output(ctx context.Context, name string, args ...string) ([]byte, error) {
	line := strings.Join(append([]string{name}, args...), " ")
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stderr = &stderr
	cmd.Cancel = func() error { return killTree(cmd) }
	cmd.WaitDelay = waitDelay
	start := time.Now()
	out, err := cmd.Output()
	elapsed := time.Since(start)
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		slog.Default().Warn("external command timed out", "command", line, "duration_seconds", elapsed.Seconds())
		return nil, fmt.Errorf("%s did not finish: %w", line, ctx.Err())
	}
	if elapsed > slowCommand {
		slog.Default().Info("external command was slow", "command", line, "duration_seconds", elapsed.Seconds())
	}
	if err != nil {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return nil, fmt.Errorf("%s: %w: %s", name, err, msg)
		}
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return out, nil
}
