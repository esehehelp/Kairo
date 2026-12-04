//go:build windows && (amd64 || arm64)

package cpupower

import "kairo/internal/pdh"

func New() Meter {
	return &pdhMeter{source: &pdh.Query{Path: EnergyMeterPowerCounter}}
}
