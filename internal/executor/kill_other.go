//go:build !windows

package executor

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"kairo/internal/processidentity"
)

const killGrace = 10 * time.Second

func prepareProcessTree(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

func killProcessTree(pid int) error {
	leader, _ := processidentity.ForPID(pid)
	members := map[int]string{}
	group := false
	if pgid, err := syscall.Getpgid(pid); err == nil && pgid == pid {
		group = true
		members = groupMembers(pid)
	} else if leader != "" {
		members[pid] = leader
	}
	target := pid
	if group {
		target = -pid
	}
	if err := syscall.Kill(target, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	go func() {
		time.Sleep(killGrace)
		if group && leader != "" {
			if l, _ := processidentity.HostProcessLiveness(pid, leader); l == processidentity.LivenessAlive {
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			}
		}
		for member, identity := range members {
			if l, _ := processidentity.HostProcessLiveness(member, identity); l == processidentity.LivenessAlive {
				_ = syscall.Kill(member, syscall.SIGKILL)
			}
		}
	}()
	return nil
}

func groupMembers(pgid int) map[int]string {
	out := map[int]string{}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return out
	}
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		body, err := os.ReadFile("/proc/" + entry.Name() + "/stat")
		if err != nil {
			continue
		}
		stat := string(body)
		end := strings.LastIndexByte(stat, ')')
		if end < 0 {
			continue
		}
		fields := strings.Fields(stat[end+1:])
		if len(fields) < 3 || fields[2] != strconv.Itoa(pgid) {
			continue
		}
		if identity, err := processidentity.LinuxIdentityFromStat(pid, stat); err == nil {
			out[pid] = identity
		}
	}
	return out
}
