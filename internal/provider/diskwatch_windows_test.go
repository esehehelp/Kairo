package provider

import (
	"context"
	"os"
	"testing"
)

func TestThisMachinesDiskEventsAreRead(t *testing.T) {
	if os.Getenv("KAIRO_DISK_EVENTS_PROBE") == "" {
		t.Skip("set KAIRO_DISK_EVENTS_PROBE to read this machine's event logs")
	}
	for _, volume := range []string{"C:", "D:", "E:", "F:"} {
		for _, d := range diskHealth(context.Background(), volume) {
			t.Logf("%s %s %q errors=%d stalls=%d last=%q unreadable=%q used=%v spare=%v media=%v", volume, d.Disk, d.Model, d.IOErrorsDay, d.StallsDay, d.LastProblem, d.EventsUnreadable, deref(d.PercentageUsed), deref(d.AvailableSpare), deref(d.MediaErrors))
		}
	}
}

func deref(v *int64) any {
	if v == nil {
		return nil
	}
	return *v
}
