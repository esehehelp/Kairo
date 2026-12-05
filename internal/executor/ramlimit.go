package executor

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	cgroupRoot      = "/sys/fs/cgroup"
	ramExceededName = "ram-exceeded"
	ramWatchEvery   = time.Second
	ramMarkLimit    = 4 << 10
)

func ramMiB(bytes int64) int64 { return (bytes + 1<<20 - 1) >> 20 }

func cgroupRAM(dir string) (int64, error) {
	stat, err := os.ReadFile(filepath.Join(dir, "memory.stat"))
	if err != nil {
		return 0, err
	}
	var used int64
	for line := range strings.SplitSeq(string(stat), "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || key != "anon" && key != "shmem" {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("memory.stat %s: %w", key, err)
		}
		used += n
	}
	if swap, err := os.ReadFile(filepath.Join(dir, "memory.swap.current")); err == nil {
		if n, err := strconv.ParseInt(strings.TrimSpace(string(swap)), 10, 64); err == nil {
			used += n
		}
	}
	return used, nil
}

func cgroupOOMKilled(dir string) bool {
	body, err := os.ReadFile(filepath.Join(dir, "memory.events"))
	if err != nil {
		return false
	}
	counts := map[string]int64{}
	for line := range strings.SplitSeq(string(body), "\n") {
		if key, value, ok := strings.Cut(strings.TrimSpace(line), " "); ok {
			counts[key], _ = strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		}
	}
	return counts["oom"] > 0 && counts["oom_kill"] > 0
}

func markRAMExceeded(runDir, why string) {
	_ = os.WriteFile(filepath.Join(runDir, ramExceededName), []byte(why), 0o644)
}

func ramMarked(runDir string) bool {
	_, err := os.Lstat(filepath.Join(runDir, ramExceededName))
	return err == nil
}

func readRAMExceeded(containerDir string) (string, bool) {
	body, err := readRegular(filepath.Join(containerDir, "run", ramExceededName), ramMarkLimit)
	if err != nil {
		return "", false
	}
	return strings.TrimSpace(string(body)), true
}
