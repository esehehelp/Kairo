package config

import "testing"

func TestAnIncusExecutorsRootPoolIsAnAttribute(t *testing.T) {
	e := Executor{ID: "ctr", Kind: KindIncus, Labels: map[string]string{"site": "pve1"}, RootPool: "pve/data"}
	attrs, err := e.Attributes()
	if err != nil || attrs[RootPoolAttribute] != "lvm-thin:pve/data" || attrs[RootReserveAttribute] != "2147483648" || attrs["runtime"] != KindIncus {
		t.Fatalf("%v %v", attrs, err)
	}
	e.RootReserveMiB = 512
	if attrs, err = e.Attributes(); err != nil || attrs[RootReserveAttribute] != "536870912" {
		t.Fatalf("%v %v", attrs, err)
	}
	for _, bad := range []Executor{
		{ID: "w", Kind: KindWSLC, RootPool: "pve/data"},
		{ID: "a", Kind: KindIncus, RootPool: "data"},
		{ID: "b", Kind: KindIncus, RootPool: "pve/data/x"},
		{ID: "c", Kind: KindIncus, RootPool: "pve/data", RootReserveMiB: -1},
		{ID: "d", Kind: KindIncus, Labels: map[string]string{RootPoolAttribute: "x"}},
	} {
		if _, err := bad.Attributes(); err == nil {
			t.Fatalf("%+v taken", bad)
		}
	}
}
