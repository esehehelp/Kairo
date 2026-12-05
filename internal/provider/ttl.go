package provider

import "time"

const (
	defaultObservationInterval = 5 * time.Second
	gpuObservationTTL          = 15 * time.Second
	slowObservationTTL         = time.Minute
	observationRounds          = 6
)

func ObservationTTL(kind string, configured, interval time.Duration) time.Duration {
	if configured > 0 {
		return configured
	}
	if interval <= 0 {
		interval = defaultObservationInterval
	}
	if kind == "nvidia" {
		return max(gpuObservationTTL, 3*interval)
	}
	return max(slowObservationTTL, observationRounds*interval)
}
