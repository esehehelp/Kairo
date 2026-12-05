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
	ramHeldName     = "ram-held"
	ramHeldEvery    = 5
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

func cgroupPeak(dir string) int64 {
	var total int64
	for _, name := range []string{"memory.peak", "memory.swap.peak"} {
		if body, err := os.ReadFile(filepath.Join(dir, name)); err == nil {
			if n, err := strconv.ParseInt(strings.TrimSpace(string(body)), 10, 64); err == nil {
				total += n
			}
		}
	}
	return total
}

func heldAtOOM(cgroup, runDir string) {
	current, peak, _ := readRAMHeld(filepath.Dir(runDir))
	if at := cgroupPeak(cgroup); at > peak {
		writeRAMHeld(runDir, current, at)
	}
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

func writeRAMHeld(runDir string, current, peak int64) {
	_ = os.WriteFile(filepath.Join(runDir, ramHeldName), fmt.Appendf(nil, "%d %d\n", current, peak), 0o644)
}

func readRAMHeld(containerDir string) (int64, int64, bool) {
	body, err := readRegular(filepath.Join(containerDir, "run", ramHeldName), ramMarkLimit)
	if err != nil {
		return 0, 0, false
	}
	fields := strings.Fields(string(body))
	if len(fields) != 2 {
		return 0, 0, false
	}
	current, err1 := strconv.ParseInt(fields[0], 10, 64)
	peak, err2 := strconv.ParseInt(fields[1], 10, 64)
	if err1 != nil || err2 != nil || current < 0 || peak < current {
		return 0, 0, false
	}
	return current, peak, true
}

func readRAMExceeded(containerDir string) (string, bool) {
	body, err := readRegular(filepath.Join(containerDir, "run", ramExceededName), ramMarkLimit)
	if err != nil {
		return "", false
	}
	return strings.TrimSpace(string(body)), true
}
