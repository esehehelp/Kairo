//go:build !windows

package processidentity

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var bootTime = sync.OnceValue(func() time.Time {
	body, err := os.ReadFile("/proc/stat")
	if err != nil {
		return time.Time{}
	}
	for _, line := range strings.Split(string(body), "\n") {
		if v, ok := strings.CutPrefix(line, "btime "); ok {
			if secs, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
				return time.Unix(secs, 0)
			}
		}
	}
	return time.Time{}
})

func startedAt(p process) time.Time {
	boot := bootTime()
	if boot.IsZero() || p.start == 0 {
		return time.Time{}
	}
	return boot.Add(time.Duration(p.start) * time.Second / 100)
}

func ExecutablePath(pid int) (string, error) {
	return os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
}

func CommandLine(pid int) (string, error) {
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		return "", err
	}
	return strings.ReplaceAll(strings.TrimRight(string(body), "\x00"), "\x00", " "), nil
}

func ForPID(pid int) (string, error) {
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", err
	}
	return LinuxIdentityFromStat(pid, string(body))
}

func LineageOf(pid int, identity string) Lineage {
	l := lineage(pid, identity, readProcess, func(pid int) ([]byte, error) {
		return os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	})
	if l.AttemptID == "" {
		l.AttemptID = attemptFromCgroup(pid, identity, readProcess, func(pid int) ([]byte, error) {
			return os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
		})
	}
	return l
}

func readProcess(pid int) (process, error) {
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return process{}, err
	}
	return linuxProcessFromStat(pid, string(body))
}

func HostProcessLiveness(pid int, expected string) (Liveness, error) {
	actual, err := readProcess(pid)
	if err != nil {
		if os.IsNotExist(err) {
			if _, procErr := os.Stat("/proc/self/stat"); procErr != nil {
				return LivenessUnknown, fmt.Errorf("procfs is unavailable: %w", procErr)
			}
			return LivenessAbsent, nil
		}
		return LivenessUnknown, err
	}
	if actual.identity == expected && !actual.exited {
		return LivenessAlive, nil
	}
	return LivenessAbsent, nil
}
