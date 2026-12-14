package dbcheck

import (
	"reflect"
	"testing"

	"kairo/internal/store"
)

func TestOnlyZeroPagesBeforeAFilesLastDataAreReported(t *testing.T) {
	for _, c := range []struct {
		zeros []int64
		pages int64
		want  []int64
	}{
		{nil, 10, nil},
		{[]int64{3, 4}, 10, []int64{3, 4}},
		{[]int64{8, 9}, 10, nil},
		{[]int64{2, 7, 8, 9}, 10, []int64{2}},
		{[]int64{0, 1, 2}, 3, nil},
	} {
		if got := insidePages(c.zeros, c.pages); !reflect.DeepEqual(got, c.want) {
			t.Fatalf("%v of %d: %v, want %v", c.zeros, c.pages, got, c.want)
		}
	}
	for name, want := range map[string]bool{"16384": true, "16384.1": true, "16384_fsm": false, "16384_vm": false, "PG_VERSION": false, "16384.x": false, "pg_filenode.map": false} {
		if relationFile(name) != want {
			t.Fatalf("%s: %v", name, !want)
		}
	}
}

func TestOnlyPagesStillZeroWhenScannedAgainAreReported(t *testing.T) {
	first := []store.DatabaseZeroPages{
		{File: "base/1/2000", Pages: []int64{3, 4, 5}, FilePages: 10},
		{File: "base/1/3000", Pages: []int64{7}, FilePages: 12},
		{File: "base/1/4000", Pages: []int64{1}, FilePages: 4},
	}
	again := []store.DatabaseZeroPages{
		{File: "base/1/2000", Pages: []int64{4, 9}, FilePages: 11},
		{File: "base/1/4000", Pages: []int64{1}, FilePages: 4},
	}
	want := []store.DatabaseZeroPages{
		{File: "base/1/2000", Pages: []int64{4}, FilePages: 11},
		{File: "base/1/4000", Pages: []int64{1}, FilePages: 4},
	}
	if got := StillZero(first, again); !reflect.DeepEqual(got, want) {
		t.Fatalf("still zero %v, want %v: pages written since the first scan (a relation extended before a checkpoint) or zero only in the second are not reported", got, want)
	}
	if got := StillZero(first, nil); got != nil {
		t.Fatalf("nothing zero when scanned again: %v", got)
	}
}
