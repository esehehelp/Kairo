package executor

import (
	"errors"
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
	initBeganName   = "began"
	ramSlackMin     = 1 << 30
	ramSlackMax     = 8 << 30
	runFileTries    = 5
)

func ramMiB(bytes int64) int64 { return (bytes + 1<<20 - 1) >> 20 }

func ramCeiling(declared int64) int64 {
	return declared + min(max(declared/4, ramSlackMin), ramSlackMax)
}

func cgroupOf(procSelf string) (string, error) {
	for line := range strings.SplitSeq(procSelf, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "0::"); ok && strings.HasPrefix(rest, "/") {
			return filepath.Join(cgroupRoot, filepath.Clean(rest)), nil
		}
	}
	return "", errors.New("no cgroup v2 entry in /proc/self/cgroup")
}

func ownCgroup() (string, error) {
	body, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", err
	}
	return cgroupOf(string(body))
}

func cgroupInt(dir, name string) (int64, bool) {
	body, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(body)), 10, 64)
	return n, err == nil
}

func residentHeld(dir string) (int64, error) {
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
	return used, nil
}

func cgroupRAM(dir string) (int64, error) {
	used, err := residentHeld(dir)
	if err != nil {
		return 0, err
	}
	if swap, ok := cgroupInt(dir, "memory.swap.current"); ok {
		used += swap
	}
	return used, nil
}

func peakHeld(dir string) (int64, bool) {
	peak, ok := cgroupInt(dir, "memory.peak")
	if !ok {
		return 0, false
	}
	current, ok := cgroupInt(dir, "memory.current")
	if !ok {
		return 0, false
	}
	resident, err := residentHeld(dir)
	if err != nil {
		return 0, false
	}
	held := peak - max(current-resident, 0)
	if swap, ok := cgroupInt(dir, "memory.swap.peak"); ok {
		held += swap
	}
	return max(held, resident), true
}

func heldAtOOM(cgroup, runDir string) {
	current, peak, _ := readRAMHeld(filepath.Dir(runDir))
	if at, ok := peakHeld(cgroup); ok && at > peak {
		writeRAMHeld(runDir, current, at)
	}
}

type oomCounts struct{ oom, kills int64 }

func cgroupOOMs(dir string) oomCounts {
	body, err := os.ReadFile(filepath.Join(dir, "memory.events"))
	if err != nil {
		return oomCounts{}
	}
	var c oomCounts
	for line := range strings.SplitSeq(string(body), "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok {
			continue
		}
		n, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		switch key {
		case "oom":
			c.oom = n
		case "oom_kill":
			c.kills = n
		}
	}
	return c
}

func cgroupOOMKilled(dir string, since oomCounts) bool {
	now := cgroupOOMs(dir)
	return now.oom > since.oom && now.kills > since.kills
}

func writeRunFile(runDir, name string, body []byte) error {
	tmp, err := os.CreateTemp(runDir, "."+name+".*")
	if err != nil {
		return err
	}
	_, werr := tmp.Write(body)
	cerr := tmp.Close()
	if err := errors.Join(werr, cerr, os.Chmod(tmp.Name(), 0o644)); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	for try := 1; ; try++ {
		err := os.Rename(tmp.Name(), filepath.Join(runDir, name))
		if err == nil {
			return nil
		}
		if try == runFileTries {
			_ = os.Remove(tmp.Name())
			return err
		}
		time.Sleep(time.Duration(try) * 20 * time.Millisecond)
	}
}

func markRAMExceeded(runDir, why string) {
	_ = writeRunFile(runDir, ramExceededName, []byte(why))
}

func ramMarked(runDir string) bool {
	_, err := os.Lstat(filepath.Join(runDir, ramExceededName))
	return err == nil
}

func writeRAMHeld(runDir string, current, peak int64) {
	_ = writeRunFile(runDir, ramHeldName, fmt.Appendf(nil, "%d %d\n", current, peak))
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
