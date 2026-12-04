package extcmd

import (
	"context"
	"os/exec"
	"strconv"
	"time"
)

const killTreeTimeout = 10 * time.Second

func killTree(cmd *exec.Cmd) error {
	ctx, cancel := context.WithTimeout(context.Background(), killTreeTimeout)
	defer cancel()
	if err := exec.CommandContext(ctx, "taskkill", "/T", "/F", "/PID", strconv.Itoa(cmd.Process.Pid)).Run(); err != nil {
		return cmd.Process.Kill()
	}
	return nil
}
