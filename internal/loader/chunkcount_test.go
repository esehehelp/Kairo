package loader

import (
	"math"
	"testing"
)

func TestAChunkCountHoldsUpToTheLargestSize(t *testing.T) {
	for _, c := range []struct{ size, chunk, want int64 }{
		{0, 4, 0}, {1, 4, 1}, {4, 4, 1}, {5, 4, 2},
		{math.MaxInt64, DefaultChunkBytes, math.MaxInt64/DefaultChunkBytes + 1},
		{math.MaxInt64, math.MaxInt64, 1},
		{math.MaxInt64 - 1, math.MaxInt64, 1},
	} {
		if got := ChunkCount(c.size, c.chunk); got != c.want {
			t.Errorf("%d bytes in chunks of %d: %d chunks, want %d", c.size, c.chunk, got, c.want)
		}
	}
}
