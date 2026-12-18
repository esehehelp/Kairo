package data

import (
	"testing"
	"time"
)

func TestAFetchIsTakenFromALiveSourceOfANodeThatStaysBeforeOneThatComesAndGoesOrIsSilent(t *testing.T) {
	src := func(store string, addr string, live, goes bool) fetchSource {
		return fetchSource{src: CopySource{StoreID: store, Addr: addr}, node: store, live: live, goes: goes}
	}
	for _, c := range []struct {
		name   string
		remote []fetchSource
		want   string
	}{
		{"the first by id when all are alike", []fetchSource{src("a", "x", true, false), src("b", "x", true, false)}, "a"},
		{"a live one before a silent one", []fetchSource{src("a", "x", false, false), src("b", "x", true, false)}, "b"},
		{"one that stays before one that comes and goes", []fetchSource{src("a", "x", true, true), src("b", "x", true, false)}, "b"},
		{"one that comes and goes, live, before a silent one", []fetchSource{src("a", "x", false, false), src("b", "x", true, true)}, "b"},
		{"a silent one with a pack server before none", []fetchSource{src("a", "", true, false), src("b", "x", false, false)}, "b"},
		{"the first when none has a pack server", []fetchSource{src("a", "", true, false), src("b", "", true, false)}, "a"},
	} {
		if got := chooseRemote(c.remote); got.src.StoreID != c.want {
			t.Fatalf("%s: %s, want %s", c.name, got.src.StoreID, c.want)
		}
	}
}

func TestAnExecutorIsLiveForAMinuteAfterItWasLastSeen(t *testing.T) {
	now := time.Now().UTC()
	for _, c := range []struct {
		seen time.Time
		live bool
	}{{now.Add(-30 * time.Second), true}, {now.Add(-2 * time.Minute), false}, {time.Time{}, false}} {
		if got := (executorInfo{seen: c.seen}).live(now); got != c.live {
			t.Fatalf("seen %v: live %v, want %v", c.seen, got, c.live)
		}
	}
}
