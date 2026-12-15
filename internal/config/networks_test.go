package config

import (
	"strings"
	"testing"
)

func TestDeclaredNetworksAreChecked(t *testing.T) {
	ok := DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{
		{Name: "management", VNI: 10001, Prefix: "10.201.1.0/24", HostsOnly: true},
		{Name: "lab-2", VNI: 10002, Prefix: "10.201.2.0/24", MTU: 1400},
	}}
	if err := ok.checkNetworks(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		want string
		f    DaemonFabric
	}{
		{"segment_prefix", DaemonFabric{Networks: ok.Networks}},
		{"name", DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{{Name: "Mgmt", VNI: 10001, Prefix: "10.201.1.0/24"}}}},
		{"twice", DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{{Name: "a", VNI: 10001, Prefix: "10.201.1.0/24"}, {Name: "a", VNI: 10002, Prefix: "10.201.2.0/24"}}}},
		{"VNI", DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{{Name: "a", VNI: 10000, Prefix: "10.201.1.0/24"}}}},
		{"VNI", DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{{Name: "a", VNI: 100000, Prefix: "10.201.1.0/24"}}}},
		{"VNI", DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{{Name: "a", VNI: 10001, Prefix: "10.201.1.0/24"}, {Name: "b", VNI: 10001, Prefix: "10.201.2.0/24"}}}},
		{"/24", DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{{Name: "a", VNI: 10001, Prefix: "10.202.1.0/24"}}}},
		{"/24", DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{{Name: "a", VNI: 10001, Prefix: "10.201.0.0/23"}}}},
		{"overlaps", DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{{Name: "a", VNI: 10001, Prefix: "10.201.1.0/24"}, {Name: "b", VNI: 10002, Prefix: "10.201.1.0/24"}}}},
		{"MTU", DaemonFabric{SegmentPrefix: "10.201.0.0/16", Networks: []FabricNetwork{{Name: "a", VNI: 10001, Prefix: "10.201.1.0/24", MTU: 9001}}}},
	} {
		if err := c.f.checkNetworks(); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%+v: %v, want an error naming %q", c.f.Networks, err, c.want)
		}
	}
}
