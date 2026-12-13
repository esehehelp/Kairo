package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestMachineApplyLetsGoOfANodesLastVolatileStoreOnlyWhenForced(t *testing.T) {
	d := newTestDaemon(t, false)
	if err := d.store.UpsertNode(context.Background(), store.Node{ID: "work", Name: "work", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareScratch(t, d.store, "work", "")
	spec := machine.Spec{Nodes: []machine.Node{{ID: "work"}}}
	if status, body := d.call(t, "POST", "/api/machines", d.admin, spec); status != http.StatusConflict || !strings.Contains(string(body), "last volatile store") {
		t.Fatalf("unforced: %d %s", status, body)
	}
	if status, body := d.call(t, "POST", "/api/machines", d.admin, map[string]any{"nodes": spec.Nodes, "force": true}); status != http.StatusOK {
		t.Fatalf("forced: %d %s", status, body)
	}
}
