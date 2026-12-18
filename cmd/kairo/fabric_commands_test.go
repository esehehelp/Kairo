package main

import (
	"strings"
	"testing"

	"kairo/internal/store"
)

func TestEachEndOfADataLinkIsShownAsItsNodeSeesIt(t *testing.T) {
	stamp := "2026-12-19T00:00:00Z"
	out := formatFabricDataLinks([]store.FabricDataLinkRow{
		{NodeID: "p14s", FabricDataLinkEnd: store.FabricDataLinkEnd{Peer: "win", Interface: "thunderbolt0", Present: true, Up: true, MTU: 1500, MaxMTU: 65522, SpeedMbps: 20000}, UpdatedAt: stamp},
		{NodeID: "win", FabricDataLinkEnd: store.FabricDataLinkEnd{Peer: "p14s", Interface: "usb4", Present: true, MTU: 62000, MaxMTU: 62000, FixedMTU: true}, UpdatedAt: stamp},
		{NodeID: "x", FabricDataLinkEnd: store.FabricDataLinkEnd{Peer: "y", Interface: "eth9"}, UpdatedAt: stamp},
	})
	for _, want := range []string{"data links", "thunderbolt0", "1500", "65522", "20000 Mb/s", "62000 (fixed)", "down", "absent (y declares none back)"} {
		if !strings.Contains(out, want) {
			t.Fatalf("%q not in:\n%s", want, out)
		}
	}
	if strings.Contains(out, "win declares none back") || strings.Contains(out, "p14s declares none back") {
		t.Fatalf("a link declared by both ends shown as one-sided:\n%s", out)
	}
	if formatFabricDataLinks(nil) != "" {
		t.Fatal("no data links shown as a table")
	}
}
