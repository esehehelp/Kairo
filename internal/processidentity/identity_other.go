//go:build !windows

package processidentity

import (
	"fmt"
	"os"
)

func ExecutablePath(pid int) (string, error) {
	return os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
}

func ForPID(pid int) (string, error) {
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", err
	}
	return LinuxIdentityFromStat(pid, string(body))
}

func LineageOf(pid int, identity string) Lineage {
	return lineage(pid, identity, readProcess, func(pid int) ([]byte, error) {
		return os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	})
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
