package datalink

import (
	"net"
	"testing"
)

func TestTheFactsOfAnInterfaceAreReadAndAnAbsentOneIsSaidAbsent(t *testing.T) {
	all, err := net.Interfaces()
	if err != nil || len(all) == 0 {
		t.Skipf("no interfaces: %v", err)
	}
	i := all[0]
	f := ReadFacts(i.Name)
	if !f.Present || f.MTU != i.MTU || f.Up != (i.Flags&net.FlagUp != 0 && i.Flags&net.FlagRunning != 0) || f.MaxMTU < 0 || f.SpeedMbps < 0 {
		t.Fatalf("%s (%+v): %+v", i.Name, i, f)
	}
	if got := ReadFacts("kairo-absent0"); got != (Facts{}) {
		t.Fatalf("an absent interface: %+v", got)
	}
}
