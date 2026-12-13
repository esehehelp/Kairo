package api

import (
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"kairo/internal/agentops"
	"kairo/internal/store"
)

const (
	clockSamples    = 8
	clockSettled    = 2
	clockConfirmed  = 3
	clockTolerance  = time.Second
	clockPlainlyOff = time.Minute
)

type clockSample struct {
	lag      time.Duration
	received time.Time
}

type agentClocks struct {
	mu      sync.Mutex
	samples map[string][]clockSample
	used    map[string]time.Duration
	told    map[string]time.Duration
}

func (c *agentClocks) forget(provider string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.samples, provider)
	delete(c.used, provider)
	delete(c.told, provider)
}

func (c *agentClocks) behind(provider string, received time.Time, lag time.Duration) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.samples == nil {
		c.samples, c.used, c.told = map[string][]clockSample{}, map[string]time.Duration{}, map[string]time.Duration{}
	}
	samples := c.samples[provider]
	if n := len(samples); n > 0 && received.Before(samples[n-1].received) {
		return c.used[provider]
	}
	samples = append(samples, clockSample{lag: lag, received: received})
	samples = samples[max(0, len(samples)-clockSamples):]
	least := samples[0].lag
	for _, s := range samples[1:] {
		least = min(least, s.lag)
	}
	if n := len(samples); n > clockSettled && samples[n-1].lag-least >= clockTolerance && samples[n-2].lag-least >= clockTolerance &&
		(samples[n-1].lag-samples[n-2].lag).Abs() < clockTolerance {
		samples = samples[n-clockSettled:]
		least = min(samples[0].lag, samples[1].lag)
	}
	c.samples[provider] = samples
	switch {
	case least.Abs() < clockTolerance:
		least = 0
	case len(samples) < clockConfirmed && least > 0 && least < clockPlainlyOff:
		least = c.used[provider]
	}
	c.used[provider] = least
	if (least - c.told[provider]).Abs() >= clockTolerance {
		c.told[provider] = least
		slog.Default().Warn("an agent's clock differs from the daemon's: its observations are taken at the daemon's time", "provider_id", provider, "behind_seconds", least.Seconds())
	}
	return least
}

func shifted(stamp string, by time.Duration) string {
	at, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return stamp
	}
	return at.Add(by).UTC().Format(time.RFC3339Nano)
}

var evidenceTimes = []string{"under_floor_since"}

func shiftedEvidence(evidence json.RawMessage, by time.Duration) json.RawMessage {
	var fields map[string]any
	if len(evidence) == 0 || json.Unmarshal(evidence, &fields) != nil {
		return evidence
	}
	changed := false
	for _, key := range evidenceTimes {
		if at, ok := fields[key].(string); ok {
			fields[key], changed = shifted(at, by), true
		}
	}
	if !changed {
		return evidence
	}
	out, err := json.Marshal(fields)
	if err != nil {
		return evidence
	}
	return out
}

func (c *agentClocks) atDaemonTime(b agentops.ObservationRequest, received time.Time) agentops.ObservationRequest {
	sent, err := time.Parse(time.RFC3339Nano, b.SentAt)
	if err != nil {
		return b
	}
	by := c.behind(b.ProviderID, received, received.Sub(sent))
	if by == 0 {
		return b
	}
	b.Observations = append([]store.Observation(nil), b.Observations...)
	for i := range b.Observations {
		o := &b.Observations[i]
		o.ObservedAt, o.ValidUntil = shifted(o.ObservedAt, by), shifted(o.ValidUntil, by)
		o.Evidence = shiftedEvidence(o.Evidence, by)
	}
	b.Claims = append([]store.ExternalClaim(nil), b.Claims...)
	for i := range b.Claims {
		l := &b.Claims[i]
		l.FirstObservedAt, l.LastObservedAt = shifted(l.FirstObservedAt, by), shifted(l.LastObservedAt, by)
	}
	return b
}
