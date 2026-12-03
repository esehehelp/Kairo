package provider

import "testing"

func TestAThinPoolsRoomKeepsATenthAndNothingPastItsMetadata(t *testing.T) {
	u, err := parseThinUsage("pve/data", "  66940387328 47.15 2.55\n")
	if err != nil || u.size != 66940387328 || u.data != 47.15 || u.metadata != 2.55 {
		t.Fatalf("%+v %v", u, err)
	}
	total, free := u.room()
	kept := u.size / 10
	if total != u.size-kept || free != int64(float64(u.size)*(100-47.15)/100)-kept {
		t.Fatalf("total %d free %d", total, free)
	}
	if _, free := (thinUsage{size: 100 << 30, data: 95, metadata: 1}).room(); free != 0 {
		t.Fatalf("a pool past its kept tenth: free %d", free)
	}
	if _, free := (thinUsage{size: 100 << 30, data: 10, metadata: 85}).room(); free != 0 {
		t.Fatalf("a pool whose metadata is near full: free %d", free)
	}
	for _, bad := range []string{"", "1 2", "x 1 2", "0 1 2", "10 x 2"} {
		if _, err := parseThinUsage("pve/data", bad); err == nil {
			t.Fatalf("%q taken", bad)
		}
	}
}

func TestAFilesystemOnAThinVolumeNamesItsPool(t *testing.T) {
	out := "  pve data 252 9\n  pve  252 5\n  pve data -1 -1\n  pve data 252 6\n  pve  252 1\n"
	if got := parseThinBacking(out, 252, 6); got != "pve/data" {
		t.Fatalf("a thin volume: %q", got)
	}
	if got := parseThinBacking(out, 252, 1); got != "" {
		t.Fatalf("a plain volume: %q", got)
	}
	if got := parseThinBacking(out, 259, 2); got != "" {
		t.Fatalf("a partition: %q", got)
	}
}
