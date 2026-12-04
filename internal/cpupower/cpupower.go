package cpupower

import "time"

type Reading struct {
	At       time.Time
	Watts    float64
	Packages int
}

type Meter interface {
	Read() (Reading, bool)
}

type None struct{}

func (None) Read() (Reading, bool) { return Reading{}, false }
