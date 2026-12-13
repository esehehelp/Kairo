package executor

import (
	"testing"

	"kairo/internal/store"
)

func TestAContainerOnTheServiceSegmentAsksItsNodeForNamesOnlyWhereTheyAreAnswered(t *testing.T) {
	launch := &store.ServiceLaunch{VNI: 10000, Subnet: "10.210.0.0/24", MTU: 1370, Address: "10.210.0.3/24", Nameserver: "10.210.0.1"}
	serves := func(address string) bool { return address == "10.210.0.1" }
	if got := serviceOf(launch, "kfb10000", serves); got.Nameserver != "10.210.0.1" || got.Address != "10.210.0.3/24" || got.Device != "kfb10000" || got.MTU != 1370 {
		t.Fatalf("on a node answering names: %+v", got)
	}
	if got := serviceOf(launch, "kfb10000", func(string) bool { return false }); got.Nameserver != "" {
		t.Fatalf("on a node not answering names: %+v", got)
	}
	if got := serviceOf(launch, "kfb10000", nil); got.Nameserver != "" {
		t.Fatalf("on a node with no fabric: %+v", got)
	}
}

func TestTheNodesNameserverGoesFirstInTheContainersResolvConf(t *testing.T) {
	old := "# image's\nsearch lan\nnameserver 192.0.2.53\r\nnameserver 10.210.0.1\n\noptions edns0\n"
	want := "nameserver 10.210.0.1\n# image's\nsearch lan\nnameserver 192.0.2.53\noptions edns0\n"
	if got := string(resolvWithNameserver([]byte(old), "10.210.0.1")); got != want {
		t.Fatalf("resolv.conf:\n%s\nwant:\n%s", got, want)
	}
	full := "nameserver 192.0.2.53\nnameserver 192.0.2.54\nnameserver 192.0.2.55\nsearch lan\n"
	if got := string(resolvWithNameserver([]byte(full), "10.210.0.1")); got != "nameserver 10.210.0.1\nnameserver 192.0.2.53\nnameserver 192.0.2.54\nsearch lan\n" {
		t.Fatalf("with three nameservers already, the resolver reads only the first three:\n%s", got)
	}
	if got := string(resolvWithNameserver(nil, "10.210.0.1")); got != "nameserver 10.210.0.1\n" {
		t.Fatalf("with no resolv.conf: %q", got)
	}
}
