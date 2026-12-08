package bench

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestReadSysBlockInfoResolvesPartitionSymlinkToParentDisk(t *testing.T) {
	root := t.TempDir()
	devBlock := filepath.Join(root, "sys", "dev", "block")
	diskDir := filepath.Join(root, "sys", "devices", "pci0000:00", "0000:00:01.0", "nvme", "nvme0", "nvme0n1")
	partDir := filepath.Join(diskDir, "nvme0n1p2")

	for _, dir := range []string{
		devBlock,
		filepath.Join(diskDir, "device"),
		filepath.Join(diskDir, "queue"),
		partDir,
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]string{
		filepath.Join(diskDir, "device", "vendor"):             "Samsung\n",
		filepath.Join(diskDir, "device", "model"):              "SSD 990 PRO 2TB\n",
		filepath.Join(diskDir, "device", "serial"):             "S73WNJ0X123456\n",
		filepath.Join(diskDir, "device", "firmware_rev"):       "4B2QJXD7\n",
		filepath.Join(diskDir, "queue", "logical_block_size"):  "512\n",
		filepath.Join(diskDir, "queue", "physical_block_size"): "4096\n",
		filepath.Join(diskDir, "queue", "rotational"):          "0\n",
		filepath.Join(partDir, "partition"):                    "2\n",
	}
	for path, body := range files {
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	relPart, err := filepath.Rel(devBlock, partDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(relPart, filepath.Join(devBlock, "259:2")); err != nil {
		t.Fatal(err)
	}
	relDisk, err := filepath.Rel(devBlock, diskDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(relDisk, filepath.Join(devBlock, "259:0")); err != nil {
		t.Fatal(err)
	}

	partInfo := map[string]any{}
	readSysBlockInfo(devBlock, "259:2", partInfo)
	wantPart := map[string]any{
		"block_device":          "259:2",
		"disk":                  "nvme0n1",
		"disk_model":            "Samsung SSD 990 PRO 2TB",
		"disk_serial":           "S73WNJ0X123456",
		"disk_revision":         "4B2QJXD7",
		"logical_sector_bytes":  int64(512),
		"physical_sector_bytes": int64(4096),
		"rotational":            int64(0),
	}
	if !reflect.DeepEqual(partInfo, wantPart) {
		t.Fatalf("partition info = %#v, want %#v", partInfo, wantPart)
	}

	diskInfo := map[string]any{}
	readSysBlockInfo(devBlock, "259:0", diskInfo)
	wantDisk := map[string]any{
		"block_device":          "259:0",
		"disk":                  "nvme0n1",
		"disk_model":            "Samsung SSD 990 PRO 2TB",
		"disk_serial":           "S73WNJ0X123456",
		"disk_revision":         "4B2QJXD7",
		"logical_sector_bytes":  int64(512),
		"physical_sector_bytes": int64(4096),
		"rotational":            int64(0),
	}
	if !reflect.DeepEqual(diskInfo, wantDisk) {
		t.Fatalf("whole-disk info = %#v, want %#v", diskInfo, wantDisk)
	}

	missingInfo := map[string]any{}
	readSysBlockInfo(devBlock, "259:99", missingInfo)
	if len(missingInfo) != 0 {
		t.Fatalf("missing block device populated info: %#v", missingInfo)
	}
}
