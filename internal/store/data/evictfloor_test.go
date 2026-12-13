package data

import (
	"testing"

	"kairo/internal/machine"
)

func TestAStoreIsEvictedDownToNoLessThanAFetchLeavesFree(t *testing.T) {
	for _, c := range []struct {
		name  string
		store machine.Store
		total int64
		want  int64
	}{
		{"a reserve below a fetch's headroom", machine.Store{ReserveFreeBytes: 512 << 20}, 1 << 40, MinFetchHeadroom},
		{"a reserve above it", machine.Store{ReserveFreeBytes: 8 << 30}, 1 << 40, 8 << 30},
		{"a tenth of a large store", machine.Store{}, 1 << 40, 1 << 40 / 10},
	} {
		if got := evictionFloor(c.store, c.total); got != c.want {
			t.Errorf("%s: evicted down to %d bytes free, not %d", c.name, got, c.want)
		}
	}
}
