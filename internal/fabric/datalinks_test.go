package fabric

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"kairo/internal/datalink"
	"kairo/internal/store"
)

func TestADataLinkIsSetToTheMostBothEndsAllowAndEachOutcomeIsSaidOnce(t *testing.T) {
	var logs bytes.Buffer
	var set []string
	failing := error(nil)
	m := &Manager{Logger: slog.New(slog.NewTextHandler(&logs, nil)), DataLinks: []datalink.Link{{Peer: "b", Interface: "tb0"}},
		readFacts: func(iface string) datalink.Facts {
			return datalink.Facts{Present: true, Up: true, MTU: 1500, MaxMTU: 65522, SpeedMbps: 20000, MAC: "02:00:00:00:00:01"}
		},
		setMTU: func(_ context.Context, iface string, mtu int) error {
			set = append(set, fmt.Sprintf("%s %d", iface, mtu))
			return failing
		}}
	facts := m.dataLinkFacts()
	want := store.FabricDataLinkEnd{Peer: "b", Interface: "tb0", Kind: store.DataLinkKindNetdev, Present: true, Up: true, MTU: 1500, MaxMTU: 65522, SpeedMbps: 20000, MAC: "02:00:00:00:00:01"}
	if len(facts) != 1 || facts[0] != want {
		t.Fatalf("facts %+v, want %+v", facts, want)
	}
	view := []store.FabricDataLink{{Peer: "b", Local: facts[0], MTU: 62000}}
	m.alignDataLinks(t.Context(), view)
	m.alignDataLinks(t.Context(), view)
	if strings.Join(set, ",") != "tb0 62000,tb0 62000" || strings.Count(logs.String(), "MTU set to the most both ends allow") != 1 {
		t.Fatalf("set %q, said:\n%s", set, logs.String())
	}
	failing = errors.New("operation not permitted")
	m.alignDataLinks(t.Context(), view)
	m.alignDataLinks(t.Context(), view)
	if strings.Count(logs.String(), "MTU not set to the most both ends allow") != 1 || !strings.Contains(logs.String(), "operation not permitted") {
		t.Fatalf("a failure said:\n%s", logs.String())
	}

	set = nil
	fixed, down, alike := facts[0], facts[0], facts[0]
	fixed.FixedMTU = true
	down.Up = false
	alike.MTU = 62000
	m.alignDataLinks(t.Context(), []store.FabricDataLink{{Peer: "b", Local: fixed, MTU: 62000}, {Peer: "b", Local: down, MTU: 62000}, {Peer: "b", Local: alike, MTU: 62000}, {Peer: "b", Local: facts[0]}})
	if len(set) != 0 {
		t.Fatalf("set %q for an end fixed, down, already alike, or with no MTU agreed", set)
	}
	if (&Manager{}).dataLinkFacts() != nil {
		t.Fatal("facts for a node with no data links")
	}
}
