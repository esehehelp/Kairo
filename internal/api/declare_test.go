package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"kairo/internal/machine"
	"kairo/internal/store"
)

func TestADeclarationWithoutItsGPUsIsRefusedAtTheDoor(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	for _, node := range []string{"node", "other"} {
		if err := d.store.UpsertNode(ctx, store.Node{ID: node, Name: node, OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	token := d.token(t, "agent", store.RoleNode, "node")
	for _, c := range []struct {
		body   string
		status int
		want   string
	}{
		{`{"node_id":"node","hash":"h","declaration":{}}`, http.StatusBadRequest, "gpus is missing"},
		{`{"node_id":"node","hash":"h","declaration":{"gpus":null}}`, http.StatusBadRequest, "gpus is missing"},
		{`{"node_id":"node","absent":true,"dry_run":true}`, http.StatusBadRequest, "needs a declaration"},
		{`{"node_id":"other","hash":"h","declaration":{"gpus":[]}}`, http.StatusForbidden, "node other"},
		{`{"node_id":"node","hash":"h","declaration":{"gpus":[]},"dry_run":true}`, http.StatusOK, `"applied":true`},
		{`{"node_id":"node","absent":true,"hash":"missing"}`, http.StatusOK, `"applied":false`},
	} {
		status, body := d.call(t, "POST", "/api/agent/declare", token, json.RawMessage(c.body))
		if status != c.status || !strings.Contains(string(body), c.want) {
			t.Errorf("%s: %d %s (want %d with %q)", c.body, status, body, c.status, c.want)
		}
	}
}

func TestANodesDeclarationIsExportedOnlyForAKnownNode(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	if err := d.store.UpsertNode(ctx, store.Node{ID: "work", Name: "work", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	status, body := d.call(t, "GET", "/api/machines/nodes/work/declaration", d.admin, nil)
	var part machine.Declaration
	if status != http.StatusOK || json.Unmarshal(body, &part) != nil || part.GPUs == nil {
		t.Fatalf("a known node: %d %s", status, body)
	}
	if status, body = d.call(t, "GET", "/api/machines/nodes/workk/declaration", d.admin, nil); status != http.StatusNotFound {
		t.Fatalf("an unknown node: %d %s", status, body)
	}
}
