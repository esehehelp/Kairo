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
	w := Executor{ID: "w", Kind: KindWSLC, RootReserveMiB: 4096}
	if attrs, err = w.Attributes(); err != nil || attrs[RootReserveAttribute] != "4294967296" || attrs[RootPoolAttribute] != "" {
		t.Fatalf("wslc: %v %v", attrs, err)
	}
	for _, bad := range []Executor{
		{ID: "w", Kind: KindWSLC, RootPool: "pve/data"},
		{ID: "w", Kind: KindWSLC, RootReserveMiB: -1},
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

func TestAnIncusExecutorsVolumeSize(t *testing.T) {
	if got := (Executor{ID: "ctr", Kind: KindIncus}).VolumeSize(); got != 40 {
		t.Fatalf("default %d", got)
	}
	if got := (Executor{ID: "ctr", Kind: KindIncus, VolumeSizeGiB: 80}).VolumeSize(); got != 80 {
		t.Fatalf("declared %d", got)
	}
	if _, err := (Executor{ID: "ctr", Kind: KindIncus, VolumeSizeGiB: 80}).Attributes(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Executor{{ID: "w", Kind: KindWSLC, VolumeSizeGiB: 30}, {ID: "n", Kind: KindIncus, VolumeSizeGiB: -1}} {
		if _, err := bad.Attributes(); err == nil {
			t.Fatalf("%+v taken", bad)
		}
	}
}

func TestAnIncusExecutorsImageCacheDays(t *testing.T) {
	if got := (Executor{ID: "ctr", Kind: KindIncus}).ImageCache(); got != 2 {
		t.Fatalf("default %d", got)
	}
	if got := (Executor{ID: "ctr", Kind: KindIncus, ImageCacheDays: 5}).ImageCache(); got != 5 {
		t.Fatalf("declared %d", got)
	}
	for _, bad := range []Executor{{ID: "w", Kind: KindWSLC, ImageCacheDays: 3}, {ID: "n", Kind: KindIncus, ImageCacheDays: -1}} {
		if _, err := bad.Attributes(); err == nil {
			t.Fatalf("%+v taken", bad)
		}
	}
}
