package executor

import (
	"testing"
	"time"
)

func TestAnObservationLoopThatStopsHoldsTheAgentsProgressBack(t *testing.T) {
	e := &Local{}
	if since := time.Since(e.LastProgress()); since > time.Second {
		t.Fatalf("nothing marked yet: %s", since)
	}
	e.markProgress("")
	e.markProgress("gpu")
	if since := time.Since(e.LastProgress()); since > time.Second {
		t.Fatalf("all fresh: %s", since)
	}
	e.progress.observed["gpu"] = time.Now().Add(-time.Hour)
	e.markProgress("")
	if since := time.Since(e.LastProgress()); since < 59*time.Minute {
		t.Fatalf("ticks go on but the gpu was last observed an hour ago: progress %s ago", since)
	}
	e.markProgress("gpu")
	if since := time.Since(e.LastProgress()); since > time.Second {
		t.Fatalf("observed again: %s", since)
	}
}
