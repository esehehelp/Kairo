package executor

import "testing"

func TestADeniedChildIsSkippedOnlyWhenItIsGoneAndHadNoChildren(t *testing.T) {
	child := processLink{pid: 20, parent: 10}
	for _, c := range []struct {
		name         string
		links, fresh []processLink
		gone         bool
	}{
		{"gone, no children", []processLink{child}, []processLink{{pid: 30, parent: 1}}, true},
		{"still under its parent", []processLink{child}, []processLink{child}, false},
		{"gone, but it had a child of its own", []processLink{child, {pid: 21, parent: 20}}, []processLink{{pid: 21, parent: 20}}, false},
		{"pid reused under another parent", []processLink{child}, []processLink{{pid: 20, parent: 99}}, true},
		{"the process list not read again", []processLink{child}, nil, false},
	} {
		if got := deniedChildGone(c.links, c.fresh, child); got != c.gone {
			t.Errorf("%s: gone %v, want %v", c.name, got, c.gone)
		}
	}
}
