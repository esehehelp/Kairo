package cpupower

import (
	"strings"
	"sync"
	"time"
)

const EnergyMeterPowerCounter = `\Energy Meter(*)\Power`

type counterSource interface {
	Open() error
	Collect() (map[string]float64, error)
}

type pdhMeter struct {
	source counterSource
	now    func() time.Time

	mu       sync.Mutex
	opened   bool
	disabled bool
}

func packageInstance(name string) bool {
	name = strings.ToLower(name)
	return strings.HasPrefix(name, "rapl_package") && strings.HasSuffix(name, "_pkg")
}

func (m *pdhMeter) Read() (Reading, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.opened {
		m.opened = true
		if err := m.source.Open(); err != nil {
			m.disabled = true
		}
	}
	if m.disabled {
		return Reading{}, false
	}
	values, err := m.source.Collect()
	if err != nil {
		return Reading{}, false
	}
	milliwatts, packages := 0.0, 0
	for name, value := range values {
		if packageInstance(name) {
			milliwatts += value
			packages++
		}
	}
	if packages == 0 {
		return Reading{}, false
	}
	now := time.Now
	if m.now != nil {
		now = m.now
	}
	return Reading{At: now(), Watts: milliwatts / 1000, Packages: packages}, true
}
