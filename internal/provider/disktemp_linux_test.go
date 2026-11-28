//go:build linux

package provider

import (
	"os"
	"path/filepath"
	"testing"
)

// A filesystem on LVM over a partition is on the partition's whole disk,
// whose hwmon (an NVMe controller's, or a SATA disk's drivetemp) gives its
// temperature in millidegrees.
func TestADiskUnderLVMAndAPartitionIsFound(t *testing.T) {
	sys := t.TempDir()
	disk := filepath.Join(sys, "nvme0n1")
	part := filepath.Join(disk, "nvme0n1p3")
	dm := filepath.Join(sys, "dm-1")
	sata := filepath.Join(sys, "sda")
	for _, d := range []string{part, filepath.Join(dm, "slaves"), filepath.Join(disk, "device", "hwmon2"), filepath.Join(sata, "device", "hwmon", "hwmon5")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for path, body := range map[string]string{
		filepath.Join(part, "partition"):                                "3\n",
		filepath.Join(disk, "device", "hwmon2", "temp1_input"):          "31850\n",
		filepath.Join(sata, "device", "hwmon", "hwmon5", "temp1_input"): "44000\n",
	} {
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(part, filepath.Join(dm, "slaves", "nvme0n1p3")); err != nil {
		t.Fatal(err)
	}
	disks := wholeDisks(dm, 0)
	if len(disks) != 1 || disks[0] != disk {
		t.Fatalf("disks of the LV %v, want %s", disks, disk)
	}
	if got := hwmonTemperature(disk); got == nil || *got != 31.85 {
		t.Fatalf("NVMe temperature %v", got)
	}
	if got := hwmonTemperature(sata); got == nil || *got != 44 {
		t.Fatalf("SATA temperature %v", got)
	}
	if got := hwmonTemperature(filepath.Join(sys, "none")); got != nil {
		t.Fatalf("a temperature from no hwmon: %v", *got)
	}
}
