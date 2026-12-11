package main

import (
	"strings"
	"testing"

	"kairo/internal/store"
)

func TestWaitsAreShownLongestFirstWithTheirReasonAndNode(t *testing.T) {
	var b strings.Builder
	report := waitReport{Since: "a", Until: "b", Waits: []store.WaitTime{
		{Project: "neo", Queue: "training", Node: "pve0", Reason: "insufficient_cpu", Seconds: 37800, Executions: 2},
		{Project: "ja2en", Queue: "eval", Reason: "dependencies", Seconds: 90, Executions: 1},
	}}
	if err := renderWaits(&b, report); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(b.String()), "\n")
	if len(lines) != 3 || !strings.HasPrefix(lines[0], "WAITED") || !strings.Contains(lines[1], "10h30m") || !strings.Contains(lines[1], "insufficient_cpu") || !strings.Contains(lines[1], "pve0") ||
		!strings.Contains(lines[2], "1m30s") || !strings.Contains(lines[2], " - ") {
		t.Fatalf("%q", b.String())
	}
	b.Reset()
	if err := renderWaits(&b, waitReport{Since: "a", Until: "b"}); err != nil || !strings.Contains(b.String(), "no execution waited") {
		t.Fatalf("%q %v", b.String(), err)
	}
}
