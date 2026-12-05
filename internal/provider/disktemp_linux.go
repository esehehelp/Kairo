package provider

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

func diskHealth(ctx context.Context, mount string) []DiskHealth {
	var st syscall.Stat_t
	if err := syscall.Stat(mount, &st); err != nil {
		return nil
	}
	dev := uint64(st.Dev)
	dir, err := filepath.EvalSymlinks(fmt.Sprintf("/sys/dev/block/%d:%d", unix.Major(dev), unix.Minor(dev)))
	if err != nil {
		return nil
	}
	var out []DiskHealth
	seen := map[string]bool{}
	for _, disk := range wholeDisks(dir, 0) {
		name := filepath.Base(disk)
		if seen[name] {
			continue
		}
		seen[name] = true
		d := DiskHealth{Disk: name, TemperatureC: hwmonTemperature(disk)}
		if model, err := os.ReadFile(filepath.Join(disk, "device", "model")); err == nil {
			d.Model = strings.TrimSpace(string(model))
		}
		smartDisk(ctx, &d, name)
		kernelDiskEvents(ctx, &d, name)
		out = append(out, d)
	}
	return out
}

func wholeDisks(dir string, depth int) []string {
	if depth > 8 {
		return nil
	}
	if slaves, _ := os.ReadDir(filepath.Join(dir, "slaves")); len(slaves) > 0 {
		var out []string
		for _, s := range slaves {
			real, err := filepath.EvalSymlinks(filepath.Join(dir, "slaves", s.Name()))
			if err == nil {
				out = append(out, wholeDisks(real, depth+1)...)
			}
		}
		return out
	}
	if _, err := os.Stat(filepath.Join(dir, "partition")); err == nil {
		dir = filepath.Dir(dir)
	}
	return []string{dir}
}

func hwmonTemperature(disk string) *float64 {
	for _, pattern := range []string{"device/hwmon*/temp1_input", "device/hwmon/hwmon*/temp1_input", "device/device/hwmon*/temp1_input"} {
		matches, _ := filepath.Glob(filepath.Join(disk, pattern))
		for _, m := range matches {
			body, err := os.ReadFile(m)
			if err != nil {
				continue
			}
			milli, err := strconv.ParseFloat(strings.TrimSpace(string(body)), 64)
			if err != nil {
				continue
			}
			c := milli / 1000
			return &c
		}
	}
	return nil
}
