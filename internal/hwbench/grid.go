package hwbench

import (
	"math"
	"slices"

	"kairo/internal/store"
)

const (
	gridStep  = 0.05
	gridFloor = 0.50
)

var (
	memoryCoreShares = []float64{1.00, 0.85}
	powerShares      = []float64{0.90, 0.80, 0.70, 0.60}
)

func shares() []float64 {
	var out []float64
	for i := 0; ; i++ {
		share := 1 - gridStep*float64(i)
		if share < gridFloor-1e-9 {
			return out
		}
		out = append(out, share)
	}
}

func Grid(kind store.BenchKind, caps *store.DeviceCapabilities) []store.DeviceSettings {
	if caps == nil {
		return nil
	}
	switch kind.Sweep {
	case store.SweepClocks, store.SweepClocksPower:
		return gpuGrid(caps, kind.Sweep == store.SweepClocksPower)
	case store.SweepFrequency:
		return cpuGrid(caps)
	}
	return nil
}

func gpuGrid(caps *store.DeviceCapabilities, power bool) []store.DeviceSettings {
	var out []store.DeviceSettings
	seen := map[string]bool{}
	add := func(s store.DeviceSettings) {
		if key := s.String(); !seen[key] {
			seen[key] = true
			out = append(out, s)
		}
	}
	clocks := caps.GraphicsClocksMHz
	graphics := slices.Contains(caps.Settings, store.SettingGraphicsClockMax) && len(clocks) != 0
	capAt := func(share float64) (int, bool) {
		if !graphics {
			return 0, false
		}
		return SnapNearest(clocks, share*float64(slices.Max(clocks)))
	}
	for _, share := range shares() {
		if clock, ok := capAt(share); ok {
			add(store.DeviceSettings{GraphicsClockMaxMHz: &clock})
		}
	}
	if slices.Contains(caps.Settings, store.SettingMemoryClock) && len(caps.MemoryClocksMHz) > 1 {
		memory := slices.Clone(caps.MemoryClocksMHz)
		slices.Sort(memory)
		slices.Reverse(memory)
		for _, share := range memoryCoreShares {
			clock, ok := capAt(share)
			for _, mhz := range memory[1:] {
				s := store.DeviceSettings{MemoryClockMHz: &mhz}
				if ok {
					s.GraphicsClockMaxMHz = &clock
				} else if share != 1 {
					continue
				}
				add(s)
			}
		}
	}
	if power && slices.Contains(caps.Settings, store.SettingPowerLimit) && caps.PowerLimitDefaultW != nil {
		for _, share := range powerShares {
			watts := int(math.Round(share * *caps.PowerLimitDefaultW))
			if caps.PowerLimitMinW != nil && float64(watts) < *caps.PowerLimitMinW || caps.PowerLimitMaxW != nil && float64(watts) > *caps.PowerLimitMaxW {
				continue
			}
			add(store.DeviceSettings{PowerLimitW: &watts})
		}
	}
	return out
}

func cpuGrid(caps *store.DeviceCapabilities) []store.DeviceSettings {
	var out []store.DeviceSettings
	switch {
	case slices.Contains(caps.Settings, store.SettingMaxPerf):
		for _, share := range shares() {
			pct := int(math.Round(share * 100))
			if caps.MaxPerfPctMin != nil && pct < *caps.MaxPerfPctMin {
				break
			}
			out = append(out, store.DeviceSettings{MaxPerfPct: &pct})
		}
	case slices.Contains(caps.Settings, store.SettingMaxFreq) && caps.MaxFreqMaxMHz != nil:
		for _, share := range shares() {
			mhz := int(math.Round(share * float64(*caps.MaxFreqMaxMHz)))
			if caps.MaxFreqMinMHz != nil && mhz < *caps.MaxFreqMinMHz {
				break
			}
			out = append(out, store.DeviceSettings{MaxFreqMHz: &mhz})
		}
	}
	return out
}
