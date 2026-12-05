package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"kairo/internal/store"
)

func TestFetchWaitSaysEachStepOfBringingOnce(t *testing.T) {
	useFakeClock(t, time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC))
	steps := []store.PlacementStatus{
		{State: "fetching", Detail: "temporal data, being packed on windows-host-1 to be brought to pve0"},
		{State: "fetching", Detail: "temporal data, being packed on windows-host-1 to be brought to pve0"},
		{State: "fetching", Detail: "temporal data, being brought to pve0 from windows-host-1"},
		{State: "fetching"},
		{State: "ready", Path: "/srv/kairo/inputs/obj_a"},
	}
	calls := 0
	server := fakeAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/data/objects/obj_a/placement" || r.URL.Query().Get("node") != "pve0" {
			t.Errorf("asked %s", r.URL)
		}
		_ = json.NewEncoder(w).Encode(steps[min(calls, len(steps)-1)])
		calls++
	}))
	defer server.Close()
	client, err := newAPIClient(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	client.ctx = context.Background()
	var out, notes strings.Builder
	if err := waitForFetchesTo(client, &out, &notes, "pve0", 0, []store.FetchedObject{{ObjectID: "obj_a", Ordered: true}}); err != nil {
		t.Fatal(err)
	}
	if got, want := out.String(), "obj_a: /srv/kairo/inputs/obj_a\n"; got != want {
		t.Fatalf("out %q, want %q", got, want)
	}
	if got, want := notes.String(), "obj_a: temporal data, being packed on windows-host-1 to be brought to pve0\nobj_a: temporal data, being brought to pve0 from windows-host-1\n"; got != want {
		t.Fatalf("notes %q, want %q", got, want)
	}
}
