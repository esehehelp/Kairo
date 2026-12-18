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
	facts := map[string]datalink.Facts{"tb0": {Present: true, Up: true, MTU: 1500, MaxMTU: 65522, SpeedMbps: 20000, MAC: "02:00:00:00:00:01"}}
	m := &Manager{Logger: slog.New(slog.NewTextHandler(&logs, nil)), DataLinks: []datalink.Link{{Peer: "b", Interface: "tb0"}},
		readFacts: func(iface string) datalink.Facts { return facts[iface] },
		setMTU: func(_ context.Context, iface string, mtu int) error {
			set = append(set, fmt.Sprintf("%s %d", iface, mtu))
			return failing
		}}
	said := m.dataLinkFacts()
	want := store.FabricDataLinkEnd{Peer: "b", Interface: "tb0", Kind: store.DataLinkKindNetdev, Present: true, Up: true, MTU: 1500, MaxMTU: 65522, SpeedMbps: 20000, MAC: "02:00:00:00:00:01"}
	if len(said) != 1 || said[0] != want {
		t.Fatalf("facts %+v, want %+v", said, want)
	}
	view := []store.FabricDataLink{{Peer: "b", Local: store.FabricDataLinkEnd{Interface: "eth0"}, MTU: 62000}}
	m.alignDataLinks(t.Context(), view)
	m.alignDataLinks(t.Context(), view)
	if strings.Join(set, ",") != "tb0 62000,tb0 62000" || strings.Count(logs.String(), "MTU set to the most both ends allow") != 1 {
		t.Fatalf("set %q (the configured interface, not the view's), said:\n%s", set, logs.String())
	}
	failing = errors.New("operation not permitted")
	m.alignDataLinks(t.Context(), view)
	m.alignDataLinks(t.Context(), view)
	if strings.Count(logs.String(), "MTU not set to the most both ends allow") != 1 || !strings.Contains(logs.String(), "operation not permitted") {
		t.Fatalf("a failure said:\n%s", logs.String())
	}

	for _, f := range []datalink.Facts{
		{Present: true, Up: true, MTU: 1500, MaxMTU: 62000, FixedMTU: true},
		{Present: true, MTU: 1500, MaxMTU: 65522},
		{Present: true, Up: true, MTU: 62000, MaxMTU: 65522},
		{Present: true, Up: true, MTU: 1500, MaxMTU: 9000},
		{},
	} {
		set = nil
		facts["tb0"] = f
		m.alignDataLinks(t.Context(), view)
		if len(set) != 0 {
			t.Fatalf("set %q for %+v", set, f)
		}
	}
	facts["tb0"] = datalink.Facts{Present: true, Up: true, MTU: 1500, MaxMTU: 65522}
	for _, v := range [][]store.FabricDataLink{{{Peer: "b"}}, {{Peer: "b", MTU: 1000}}, {{Peer: "c", MTU: 62000}}} {
		set = nil
		m.alignDataLinks(t.Context(), v)
		if len(set) != 0 {
			t.Fatalf("set %q for a view %+v that agrees on no MTU for b", set, v)
		}
	}

	set, failing = nil, nil
	logs.Reset()
	facts["tb0"] = datalink.Facts{Index: 19, Present: true, Up: true, MTU: 1500, MaxMTU: 65522}
	m.alignDataLinks(t.Context(), view)
	facts["tb0"] = datalink.Facts{Index: 68, Present: true, Up: true, MTU: 1500, MaxMTU: 65522}
	m.alignDataLinks(t.Context(), view)
	if len(set) != 2 || strings.Count(logs.String(), "MTU set to the most both ends allow") != 2 || !strings.Contains(logs.String(), "index=68") {
		t.Fatalf("an interface made again under its name was set %q, said:\n%s", set, logs.String())
	}

	set = nil
	m.DataLinks = append(m.DataLinks, datalink.Link{Peer: "c", Interface: "tb0"})
	m.alignDataLinks(t.Context(), []store.FabricDataLink{{Peer: "b", MTU: 62000}, {Peer: "c", MTU: 9000}})
	if strings.Join(set, ",") != "tb0 9000" {
		t.Fatalf("an interface shared by two peers set %q, want the smaller of their MTUs", set)
	}
	if (&Manager{}).dataLinkFacts() != nil {
		t.Fatal("facts for a node with no data links")
	}
}
