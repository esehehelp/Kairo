package store

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestTheBuildOfEachLiveNodesAgentIsKeptAndAnotherThanTheDaemonsIsAlerted(t *testing.T) {
	store := openCoordinationStore(t)
	setupSchedulerInventory(t, store)
	ctx := context.Background()
	store.build = "aaaaaaaaaaaa"
	store.started = time.Now().UTC().Add(-time.Hour)
	builds := func() []NodeBuild {
		t.Helper()
		got, err := store.LiveNodeBuilds(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	alerts := func() []ControlAlert {
		t.Helper()
		all, err := store.ControlAlerts(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var out []ControlAlert
		for _, a := range all {
			if a.Kind == AlertAgentBuild {
				out = append(out, a)
			}
		}
		return out
	}
	node := Node{ID: "node", Name: "node", OS: "windows", Architecture: "amd64", Enabled: true}
	register := func(build string) {
		t.Helper()
		if err := store.UpsertNode(ctx, node); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordNodeBuild(ctx, node.ID, build); err != nil {
			t.Fatal(err)
		}
	}
	if got := builds(); len(got) != 1 || got[0] != (NodeBuild{NodeID: "node"}) {
		t.Fatalf("a live node whose agent has not said its build: %+v", got)
	}
	if got := alerts(); len(got) != 1 || got[0].NodeID != "node" || !strings.Contains(got[0].Message, "does not say its build, so it is older than the daemon's aaaaaaaaaaaa") ||
		got[0].Since != formatInstant(store.started, time.UTC) {
		t.Fatalf("alerts on an agent that does not say its build: %+v", got)
	}
	register("bbbbbbbbbbbb")
	first := builds()
	if len(first) != 1 || first[0].Build != "bbbbbbbbbbbb" || first[0].Since == "" {
		t.Fatalf("an agent's build: %+v", first)
	}
	if got := alerts(); len(got) != 1 || !strings.Contains(got[0].Message, "runs build bbbbbbbbbbbb, the daemon aaaaaaaaaaaa") {
		t.Fatalf("alerts on an agent of another build: %+v", got)
	}
	time.Sleep(2 * time.Millisecond)
	register("bbbbbbbbbbbb")
	if err := store.UpsertNode(ctx, node); err != nil {
		t.Fatal(err)
	}
	if got := builds(); len(got) != 1 || got[0] != first[0] {
		t.Fatalf("the same build said again, or the node written without one, changed what is kept: %+v, was %+v", got, first)
	}
	register("aaaaaaaaaaaa")
	if got := alerts(); len(got) != 0 {
		t.Fatalf("alerted on an agent of the daemon's build: %+v", got)
	}
	if got := builds(); len(got) != 1 || got[0].Build != "aaaaaaaaaaaa" || got[0].Since == first[0].Since {
		t.Fatalf("a new build kept the time of the one before: %+v, was %+v", got, first)
	}
	register("")
	if got := alerts(); len(got) != 1 || !strings.Contains(got[0].Message, "does not say its build") {
		t.Fatalf("an older agent put back in place of a newer one: %+v", got)
	}
	if err := store.UpsertNode(ctx, Node{ID: "quiet", Name: "quiet", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordNodeBuild(ctx, "quiet", "cccccccccccc"); err != nil {
		t.Fatal(err)
	}
	if got := builds(); len(got) != 1 || got[0].NodeID != "node" {
		t.Fatalf("a node with nothing current of its own is listed: %+v", got)
	}
	store.build = "unknown"
	if got := alerts(); len(got) != 0 {
		t.Fatalf("alerted while the daemon does not know its own build: %+v", got)
	}
}
