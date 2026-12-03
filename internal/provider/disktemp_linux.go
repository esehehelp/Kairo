//go:build linux

package provider

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// Disk temperatures on Linux: the whole disks a mount point's filesystem is
// on, found through sysfs (/sys/dev/block/MAJ:MIN, a partition's disk, a
// device mapper's or md's slaves: LVM and its thin pools), and of each its
// hwmon temperature: an NVMe controller's, or a SATA disk's once the
// drivetemp module is loaded. A filesystem on no block device (ZFS, a
// network one) gives none.

// diskHealth is the temperature of each whole disk the filesystem mounted at
// mount is on.
func diskHealth(mount string) []DiskHealth {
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
		smartDisk(&d, name)
		kernelDiskEvents(&d, name)
		out = append(out, d)
	}
	return out
}

// wholeDisks are the sysfs directories of the whole disks under the block
// device at dir.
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
		dir = filepath.Dir(dir) // a partition: its disk
	}
	return []string{dir}
}

// hwmonTemperature is the first temperature (temp1_input, millidegrees) a
// disk's hwmon gives: an NVMe controller's (device/hwmonN, or
// device/device/hwmonN), a SCSI disk's (device/hwmon/hwmonN).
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
