package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestADataLinkIsPairedFromBothEndsAndEachEndIsToldTheMostBothAllow(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	for _, id := range []string{"a", "b"} {
		if err := store.UpsertNode(ctx, Node{ID: id, Name: id, OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	end := func(peer string, mtu, largest int, fixed bool) FabricDataLinkEnd {
		return FabricDataLinkEnd{Peer: peer, Interface: "tb0", Kind: DataLinkKindNetdev, Present: true, Up: true, MTU: mtu, MaxMTU: largest, SpeedMbps: 20000, MAC: "02:00:00:00:00:01", FixedMTU: fixed}
	}
	sync := func(node string, links ...FabricDataLinkEnd) FabricView {
		t.Helper()
		view, err := store.SyncFabric(ctx, node, FabricPlan{Prefix: "10.66.0.0/16"}, FabricSelf{PublicKey: fabricKey(node[0]), ListenPort: 51820, DataLinks: links})
		if err != nil {
			t.Fatal(err)
		}
		return view
	}
	alerts := func() []ControlAlert {
		t.Helper()
		all, err := store.ControlAlerts(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var out []ControlAlert
		for _, a := range all {
			if a.Kind == AlertDataLink {
				out = append(out, a)
			}
		}
		return out
	}
	settle := func() {
		t.Helper()
		if _, err := store.db.ExecContext(ctx, `UPDATE fabric_data_links SET updated_at=$1`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)); err != nil {
			t.Fatal(err)
		}
	}

	a := sync("a", end("b", 1500, 65522, false))
	if len(a.DataLinks) != 1 || a.DataLinks[0].Remote != nil || a.DataLinks[0].MTU != 0 || a.DataLinks[0].Local.MaxMTU != 65522 {
		t.Fatalf("a link its peer has not declared: %+v", a.DataLinks)
	}
	if got := alerts(); len(got) != 0 {
		t.Fatalf("a peer not on the fabric was alerted on: %+v", got)
	}
	sync("b")
	if got := alerts(); len(got) != 1 || got[0].NodeID != "b" || got[0].Subject != "a-b" || !strings.Contains(got[0].Message, "b declares none back") {
		t.Fatalf("a link declared by one end only: %+v", got)
	}

	b := sync("b", end("a", 62000, 62000, true))
	if len(b.DataLinks) != 1 || b.DataLinks[0].Remote == nil || b.DataLinks[0].Remote.MTU != 1500 || b.DataLinks[0].MTU != 62000 {
		t.Fatalf("the fixed end's view: %+v", b.DataLinks)
	}
	a = sync("a", end("b", 1500, 65522, false))
	if a.DataLinks[0].MTU != 62000 || a.DataLinks[0].Remote == nil || !a.DataLinks[0].Remote.FixedMTU {
		t.Fatalf("the end that can change its MTU is told the fixed end's: %+v", a.DataLinks)
	}
	if got := alerts(); len(got) != 0 {
		t.Fatalf("ends that differ just after a change were alerted on: %+v", got)
	}
	settle()
	if got := alerts(); len(got) != 1 || got[0].Subject != "a-b" || !strings.Contains(got[0].Message, "frames of 1500 bytes from a") || !strings.Contains(got[0].Message, "a's agent did not set tb0's MTU") {
		t.Fatalf("ends left apart: %+v", got)
	}

	var before, after string
	read := func() string {
		t.Helper()
		var at string
		if err := store.db.QueryRowContext(ctx, `SELECT updated_at FROM fabric_data_links WHERE node_id='a'`).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	before = read()
	sync("a", end("b", 1500, 65522, false))
	if after = read(); after != before {
		t.Fatalf("the same facts said again were written again: %s, was %s", after, before)
	}
	sync("a", end("b", 62000, 65522, false))
	if after = read(); after == before {
		t.Fatal("changed facts were not written")
	}
	settle()
	if got := alerts(); len(got) != 0 {
		t.Fatalf("ends set alike were alerted on: %+v", got)
	}

	down := end("b", 62000, 65522, false)
	down.Up = false
	if a = sync("a", down); a.DataLinks[0].MTU != 0 {
		t.Fatalf("an MTU was agreed with an end down: %+v", a.DataLinks)
	}
	sync("a")
	rows, err := store.FabricDataLinks(ctx)
	if err != nil || len(rows) != 1 || rows[0].NodeID != "b" {
		t.Fatalf("a link no longer declared was kept: %+v %v", rows, err)
	}
	for _, bad := range [][]FabricDataLinkEnd{
		{end("b", 1500, 0, false), end("b", 1500, 0, false)},
		{{Peer: "b", Interface: "tb0", Kind: "rdma"}},
		{{Peer: "", Interface: "tb0", Kind: DataLinkKindNetdev}},
		{{Peer: "b", Interface: "tb0", Kind: DataLinkKindNetdev, MTU: -1}},
	} {
		if _, err := store.SyncFabric(ctx, "a", FabricPlan{Prefix: "10.66.0.0/16"}, FabricSelf{PublicKey: fabricKey('a'), ListenPort: 51820, DataLinks: bad}); !errors.Is(err, ErrFabric) {
			t.Fatalf("data links %+v taken: %v", bad, err)
		}
	}
}

func TestTheMTUBothEndsAllowTakesAFixedEndsAsItsLargest(t *testing.T) {
	up := func(mtu, largest int, fixed bool) FabricDataLinkEnd {
		return FabricDataLinkEnd{Present: true, Up: true, MTU: mtu, MaxMTU: largest, FixedMTU: fixed}
	}
	for _, c := range []struct {
		a, b FabricDataLinkEnd
		want int
	}{
		{up(1500, 65522, false), up(62000, 62000, true), 62000},
		{up(1500, 65522, false), up(1500, 9000, false), 9000},
		{up(1500, 0, false), up(9000, 9000, false), 1500},
		{up(1500, 65522, false), up(1000, 1000, true), 0},
		{up(1500, 65522, false), FabricDataLinkEnd{Present: true, MTU: 9000, MaxMTU: 9000}, 0},
	} {
		if got := agreedDataLinkMTU(c.a, c.b); got != c.want {
			t.Fatalf("%+v and %+v: %d, want %d", c.a, c.b, got, c.want)
		}
	}
}
