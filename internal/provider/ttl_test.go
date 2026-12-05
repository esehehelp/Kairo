package provider

import (
	"testing"
	"time"
)

func TestAnObservationLastsAsLongAsItsRoundsTake(t *testing.T) {
	for _, c := range []struct {
		kind                 string
		configured, interval time.Duration
		want                 time.Duration
	}{
		{"filesystem", 0, 5 * time.Second, time.Minute},
		{"host", 0, 0, time.Minute},
		{"filesystem", 0, 20 * time.Second, 2 * time.Minute},
		{"filesystem", 30 * time.Second, 5 * time.Second, 30 * time.Second},
		{"nvidia", 0, 5 * time.Second, 15 * time.Second},
		{"nvidia", 0, 10 * time.Second, 30 * time.Second},
	} {
		if got := ObservationTTL(c.kind, c.configured, c.interval); got != c.want {
			t.Errorf("%s, configured %s, every %s: %s, want %s", c.kind, c.configured, c.interval, got, c.want)
		}
	}
}
