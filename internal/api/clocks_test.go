package api

import (
	"testing"
	"time"

	"kairo/internal/agentops"
	"kairo/internal/store"
)

func TestObservationsOfAnAgentWhoseClockIsOffAreTakenAtTheDaemonsTime(t *testing.T) {
	base := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	stamp := func(at time.Time) string { return at.Format(time.RFC3339Nano) }
	batch := func(provider string, observed time.Time, skew time.Duration) agentops.ObservationRequest {
		return agentops.ObservationRequest{ProviderID: provider, SentAt: stamp(observed.Add(skew)),
			Observations: []store.Observation{{ResourceID: "gpu", ObservedAt: stamp(observed.Add(skew)), ValidUntil: stamp(observed.Add(skew + 15*time.Second))}},
			Claims:       []store.ExternalClaim{{ResourceID: "gpu", FirstObservedAt: stamp(observed.Add(skew)), LastObservedAt: stamp(observed.Add(skew))}}}
	}
	for name, skew := range map[string]time.Duration{"behind": -10 * time.Minute, "ahead": 10 * time.Minute, "in step": 0, "a little off": -300 * time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			var clocks agentClocks
			at := base
			for i, delay := range []time.Duration{20 * time.Millisecond, 20 * time.Second, 5 * time.Millisecond} {
				at = at.Add(time.Minute)
				got := clocks.atDaemonTime(batch("p", at, skew), at.Add(delay))
				observed, _ := time.Parse(time.RFC3339Nano, got.Observations[0].ObservedAt)
				until, _ := time.Parse(time.RFC3339Nano, got.Observations[0].ValidUntil)
				last, _ := time.Parse(time.RFC3339Nano, got.Claims[0].LastObservedAt)
				if off := observed.Sub(at); off.Abs() > 400*time.Millisecond {
					t.Fatalf("batch %d, %s on its way: taken %s off the daemon's time", i, delay, off)
				}
				if until.Sub(observed) != 15*time.Second || !last.Equal(observed) {
					t.Fatalf("batch %d: observed %s, valid until %s, claimed %s", i, observed, until, last)
				}
			}
		})
	}
	var clocks agentClocks
	old := batch("p", base, -10*time.Minute)
	old.SentAt = ""
	if got := clocks.atDaemonTime(old, base); got.Observations[0].ObservedAt != old.Observations[0].ObservedAt {
		t.Fatalf("an agent that does not say when it sent was shifted to %s", got.Observations[0].ObservedAt)
	}
	for range clockSamples {
		clocks.atDaemonTime(batch("p", base, -10*time.Minute), base)
	}
	if got := clocks.atDaemonTime(batch("p", base, 0), base); got.Observations[0].ObservedAt != stamp(base) {
		t.Fatalf("a clock set right again is still shifted: %s", got.Observations[0].ObservedAt)
	}
}
