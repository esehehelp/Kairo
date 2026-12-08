package executor

import (
	"os/exec"
	"syscall"
)

func ownProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= syscall.CREATE_NEW_PROCESS_GROUP
}

func killGroup(cmd *exec.Cmd) error {
	if err := killProcessTree(cmd.Process.Pid); err != nil {
		return cmd.Process.Kill()
	}
	return nil
}
