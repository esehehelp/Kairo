package data

import (
	"math"
	"testing"

	"kairo/internal/loader"
)

func TestAStreamPlanReadsWhatItsSourcesHold(t *testing.T) {
	if reads, err := loader.MixCounts([]int{1, 1}, 5); err != nil || reads[0]+reads[1] != 5 {
		t.Fatalf("5 records over weights [1,1]: %v %v", reads, err)
	}
	for _, c := range []struct {
		name    string
		weights []int
		sources []SourcePlan
		wanted  int64
		want    int64
		exact   bool
	}{
		{"one epoch of 10", []int{1}, []SourcePlan{{Files: 1, Counted: 1, EpochRecords: 10, EpochLimit: 1}}, 100, 10, true},
		{"three epochs of 10", []int{1}, []SourcePlan{{Files: 1, Counted: 1, EpochRecords: 10, EpochLimit: 3}}, 100, 30, true},
		{"no limit", []int{1}, []SourcePlan{{Files: 1, Counted: 1, EpochRecords: 10}}, 100, 100, true},
		{"an empty source", []int{1, 1}, []SourcePlan{{Files: 1, Counted: 1, EpochRecords: 10}, {Files: 1, Counted: 1}}, 100, 1, true},
		{"a source with no files", []int{1, 1}, []SourcePlan{{Files: 1, Counted: 1, EpochRecords: 10}, {}}, 100, 1, true},
		{"the second runs out", []int{1, 1}, []SourcePlan{{Files: 1, Counted: 1, EpochRecords: 100, EpochLimit: 1}, {Files: 1, Counted: 1, EpochRecords: 3, EpochLimit: 1}}, 100, 7, true},
		{"counts not known", []int{1}, []SourcePlan{{Files: 2, Counted: 1, EpochRecords: 10, EpochLimit: 1}}, 100, 100, false},
		{"counted past int64", []int{1}, []SourcePlan{{Files: 1, Counted: 1, EpochRecords: math.MaxInt64, EpochLimit: 2}}, 100, 100, true},
	} {
		if got, exact := readableRecords(c.weights, c.sources, c.wanted); got != c.want || exact != c.exact {
			t.Errorf("%s: %d readable (exact %v), want %d (%v)", c.name, got, exact, c.want, c.exact)
		}
	}
}
