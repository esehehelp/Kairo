package api

import (
	"log/slog"
	"sync"
	"time"

	"kairo/internal/agentops"
	"kairo/internal/store"
)

const (
	clockSamples   = 8
	clockTolerance = time.Second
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
	c.lags[provider] = lags
	least := lags[0]
	for _, l := range lags[1:] {
		least = min(least, l)
	}
	if least.Abs() < clockTolerance {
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
	}
	b.Claims = append([]store.ExternalClaim(nil), b.Claims...)
	for i := range b.Claims {
		l := &b.Claims[i]
		l.FirstObservedAt, l.LastObservedAt = shifted(l.FirstObservedAt, by), shifted(l.LastObservedAt, by)
	}
	return b
}
