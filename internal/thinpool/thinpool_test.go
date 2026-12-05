package thinpool

import "testing"

func TestAThinPoolsRoomKeepsATenthAndNothingPastItsMetadata(t *testing.T) {
	u, err := Parse("pve/data", "  66940387328 47.15 2.55\n")
	if err != nil || u.Size != 66940387328 || u.Data != 47.15 || u.Metadata != 2.55 {
		t.Fatalf("%+v %v", u, err)
	}
	total, free := u.Room()
	kept := u.Size / 10
	if total != u.Size-kept || free != int64(float64(u.Size)*(100-47.15)/100)-kept {
		t.Fatalf("total %d free %d", total, free)
	}
	if _, free := (Usage{Size: 100 << 30, Data: 95, Metadata: 1}).Room(); free != 0 {
		t.Fatalf("a pool past its kept tenth: free %d", free)
	}
	if _, free := (Usage{Size: 100 << 30, Data: 10, Metadata: 85}).Room(); free != 0 {
		t.Fatalf("a pool whose metadata is near full: free %d", free)
	}
	for _, bad := range []string{"", "1 2", "x 1 2", "0 1 2", "10 x 2"} {
		if _, err := Parse("pve/data", bad); err == nil {
			t.Fatalf("%q taken", bad)
		}
	}
}

func TestAThinPoolsEngineBytesAreWhatItsOtherVolumesDoNotHold(t *testing.T) {
	u := Usage{Size: 1000, Data: 50}
	volumes := "  containers_kairo--att--1 400 10.00\n  images_abc 400  \n  kairo-volatile 600 50.00\n  root 100  \n  vm-100-disk-0 200 25.00\n"
	if got := EngineBytes(u, volumes); got != 500-300-50 {
		t.Fatalf("engine bytes %d", got)
	}
	if got := EngineBytes(Usage{Size: 1000, Data: 10}, volumes); got != 0 {
		t.Fatalf("engine bytes below nothing %d", got)
	}
}

func TestAFilesystemOnAThinVolumeNamesItsPool(t *testing.T) {
	out := "  pve data 252 9\n  pve  252 5\n  pve data -1 -1\n  pve data 252 6\n  pve  252 1\n"
	if got := ParseBacking(out, 252, 6); got != "pve/data" {
		t.Fatalf("a thin volume: %q", got)
	}
	if got := ParseBacking(out, 252, 1); got != "" {
		t.Fatalf("a plain volume: %q", got)
	}
	if got := ParseBacking(out, 259, 2); got != "" {
		t.Fatalf("a partition: %q", got)
	}
}
