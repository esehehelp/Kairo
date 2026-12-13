package api

import (
	"encoding/json"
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
	var ahead agentClocks
	at := base
	for range clockSamples {
		at = at.Add(15 * time.Second)
		ahead.atDaemonTime(batch("q", at, 10*time.Minute), at)
	}
	for i := range clockSettled {
		at = at.Add(15 * time.Second)
		got := ahead.atDaemonTime(batch("q", at, 0), at)
		if i == clockSettled-1 && got.Observations[0].ObservedAt != stamp(at) {
			t.Fatalf("a clock that was ahead and is set right is still shifted after %d batches: %s, not %s", clockSettled, got.Observations[0].ObservedAt, stamp(at))
		}
	}
	var restarted agentClocks
	at = base
	for i := range clockConfirmed {
		at = at.Add(15 * time.Second)
		late := batch("s", at, 0)
		late.SentAt = stamp(at.Add(-3 * time.Second))
		got := restarted.atDaemonTime(late, at)
		if shiftedBy := got.Observations[0].ObservedAt != late.Observations[0].ObservedAt; shiftedBy != (i == clockConfirmed-1) {
			t.Fatalf("batch %d sent 3 s before it arrived: shifted %v", i, shiftedBy)
		}
	}
	var low agentClocks
	floor := batch("r", base, -10*time.Minute)
	floor.Observations[0].Evidence = []byte(`{"under_floor_since":"` + stamp(base.Add(-10*time.Minute-time.Minute)) + `","free":1}`)
	got := low.atDaemonTime(floor, base)
	var evidence struct {
		Since string `json:"under_floor_since"`
	}
	if err := json.Unmarshal(got.Observations[0].Evidence, &evidence); err != nil || evidence.Since != stamp(base.Add(-time.Minute)) {
		t.Fatalf("under_floor_since kept on the agent's clock: %s %v", got.Observations[0].Evidence, err)
	}
}

func TestAClockEstimateIsNotMisledByDelaysOrOldRequests(t *testing.T) {
	base := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	lagOf := func(c *agentClocks, provider string, received time.Time, lag time.Duration) time.Duration {
		return c.behind(provider, received, lag)
	}
	var ahead agentClocks
	if got := lagOf(&ahead, "a", base, -45*time.Second); got != -45*time.Second {
		t.Fatalf("the first batch sent 45 s after it arrived: shifted by %s", got)
	}
	var steady agentClocks
	at := base
	for range clockSamples {
		at = at.Add(5 * time.Second)
		lagOf(&steady, "s", at, 20*time.Millisecond)
	}
	for i, delay := range []time.Duration{45 * time.Second, 35 * time.Second, 20 * time.Second} {
		at = at.Add(5 * time.Second)
		if got := lagOf(&steady, "s", at, delay); got != 0 {
			t.Fatalf("delayed batch %d (%s): shifted by %s", i, delay, got)
		}
	}
	for _, c := range []struct {
		name string
		lag  time.Duration
	}{{"30 s ahead", -30 * time.Second}, {"30 s behind", 30 * time.Second}} {
		var clocks agentClocks
		at := base
		for range clockSamples {
			at = at.Add(5 * time.Second)
			lagOf(&clocks, "p", at, c.lag)
		}
		for i := range 3 {
			at = at.Add(5 * time.Second)
			lag := c.lag + 2*time.Second
			if i == 2 {
				lag = c.lag
			}
			if got := lagOf(&clocks, "p", at, lag); (got - c.lag).Abs() > 2*time.Second {
				t.Fatalf("%s, batch %d after two delayed by 2 s: shifted by %s", c.name, i, got)
			}
		}
	}
	var fixed agentClocks
	at = base
	for range clockSamples {
		at = at.Add(5 * time.Second)
		lagOf(&fixed, "f", at, -10*time.Minute)
	}
	stale := at.Add(time.Second)
	for range clockSettled {
		at = at.Add(5 * time.Second)
		lagOf(&fixed, "f", at, 0)
	}
	if got := lagOf(&fixed, "f", stale, -10*time.Minute); got != 0 {
		t.Fatalf("a request received before the clock was set right, handled late: shifted by %s", got)
	}
	if got := lagOf(&fixed, "f", at.Add(5*time.Second), 0); got != 0 {
		t.Fatalf("the batch after a late old request: shifted by %s", got)
	}
	var restarted agentClocks
	at = base
	for range clockSamples {
		at = at.Add(5 * time.Second)
		lagOf(&restarted, "r", at, -10*time.Minute)
	}
	restarted.forget("r")
	if got := lagOf(&restarted, "r", at.Add(time.Minute), 0); got != 0 {
		t.Fatalf("the first batch of an agent registered again with its clock set right: shifted by %s", got)
	}
}
