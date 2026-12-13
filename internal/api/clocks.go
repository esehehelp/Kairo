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

type agentClocks struct {
	mu   sync.Mutex
	lags map[string][]time.Duration
	told map[string]time.Duration
}

func (c *agentClocks) behind(provider string, lag time.Duration) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lags == nil {
		c.lags, c.told = map[string][]time.Duration{}, map[string]time.Duration{}
	}
	lags := append(c.lags[provider], lag)
	lags = lags[max(0, len(lags)-clockSamples):]
	least := lags[0]
	for _, l := range lags[1:] {
		least = min(least, l)
	}
	if n := len(lags); n > clockSettled && lags[n-1]-least >= clockTolerance && lags[n-2]-least >= clockTolerance {
		lags = lags[n-clockSettled:]
		least = min(lags[0], lags[1])
	}
	c.lags[provider] = lags
	if least.Abs() < clockTolerance || len(lags) < clockConfirmed && least.Abs() < clockPlainlyOff {
		least = 0
	}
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
	by := c.behind(b.ProviderID, received.Sub(sent))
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
