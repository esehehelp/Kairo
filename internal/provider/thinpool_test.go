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
