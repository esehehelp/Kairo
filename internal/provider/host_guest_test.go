package provider

import (
	"encoding/json"
	"testing"
)

func TestTheAgentsVMRAMItDoesNotHoldIsFreeForItsContainers(t *testing.T) {
	h := &Host{ProviderID: "host", NodeID: "n"}
	snap := h.snapshotWithGuest(64<<30, 6<<30, 20<<30, 7<<30)
	free := *snap.Observations[1].FreeBytes
	if free != 6<<30+20<<30-7<<30-guestOverhead {
		t.Fatalf("free %d", free)
	}
	var ev map[string]int64
	if err := json.Unmarshal(snap.Observations[1].Evidence, &ev); err != nil || ev["host_free_bytes"] != 6<<30 || ev["vm_slack_bytes"] != 12<<30 || ev["vm_resident_bytes"] != 20<<30 || ev["vm_held_bytes"] != 7<<30 {
		t.Fatalf("evidence %v %v", ev, err)
	}
	if snap := h.snapshotWithGuest(64<<30, 6<<30, 8<<30, 7<<30); *snap.Observations[1].FreeBytes != 6<<30 || string(snap.Observations[1].Evidence) != `{}` {
		t.Fatalf("a VM holding no more than its work and overhead: %d %s", *snap.Observations[1].FreeBytes, snap.Observations[1].Evidence)
	}
	if snap := h.snapshotWithGuest(16<<30, 10<<30, 30<<30, 0); *snap.Observations[1].FreeBytes != 16<<30 {
		t.Fatalf("free past the total: %d", *snap.Observations[1].FreeBytes)
	}
}

func TestAHostWhoseAttemptsRunInAVMSeesNoMoreRAMThanTheVMHas(t *testing.T) {
	h := &Host{ProviderID: "host", NodeID: "n"}
	snap := boundByGuest(h.snapshotWithGuest(64<<30, 38<<30, 20<<30, 7<<30), 30<<30, 7<<30)
	total, free := *snap.Observations[1].TotalBytes, *snap.Observations[1].FreeBytes
	if total != 30<<30 || free != 30<<30-7<<30-guestOverhead {
		t.Fatalf("a 30 GiB VM on a 64 GiB host: total %d, free %d", total, free)
	}
	var ev map[string]int64
	if err := json.Unmarshal(snap.Observations[1].Evidence, &ev); err != nil || ev["vm_total_bytes"] != 30<<30 || ev["host_free_bytes"] != 38<<30 {
		t.Fatalf("evidence %v %v", ev, err)
	}
	idle := boundByGuest(h.snapshot(64<<30, 50<<30), 30<<30, -1)
	if *idle.Observations[1].TotalBytes != 30<<30 || *idle.Observations[1].FreeBytes != 30<<30 {
		t.Fatalf("an idle VM: total %d, free %d", *idle.Observations[1].TotalBytes, *idle.Observations[1].FreeBytes)
	}
	tight := boundByGuest(h.snapshot(64<<30, 4<<30), 30<<30, -1)
	if *tight.Observations[1].FreeBytes != 4<<30 {
		t.Fatalf("a host with less free than the VM: free %d", *tight.Observations[1].FreeBytes)
	}
	unknown := boundByGuest(h.snapshot(64<<30, 50<<30), 0, -1)
	if *unknown.Observations[1].TotalBytes != 64<<30 || *unknown.Observations[1].FreeBytes != 50<<30 {
		t.Fatalf("a VM of unknown size: total %d, free %d", *unknown.Observations[1].TotalBytes, *unknown.Observations[1].FreeBytes)
	}
	h.SetGuestMemory(func() (int64, bool) { return 30 << 30, true })
	if got := h.guestTotal(); got != 30<<30 {
		t.Fatalf("guest total %d", got)
	}
}
