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
