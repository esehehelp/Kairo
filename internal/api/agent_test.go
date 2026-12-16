package api

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"kairo/internal/store"
)

func TestAgentRegistrationSetsBootTimeFromUptime(t *testing.T) {
	d := newTestDaemon(t, false)
	token := d.token(t, "agent", store.RoleNode, "remote")
	body := map[string]any{"node": store.Node{ID: "remote", Name: "remote", OS: "linux", Architecture: "amd64"}, "uptime_seconds": 3600.25}
	db, err := sql.Open("pgx", d.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	register := func() string {
		t.Helper()
		if status, response := d.call(t, http.MethodPost, "/api/agent/register", token, body); status != http.StatusOK {
			t.Fatalf("register: %d %s", status, response)
		}
		var bootedAt string
		if err := db.QueryRow(`SELECT booted_at FROM nodes WHERE id='remote'`).Scan(&bootedAt); err != nil {
			t.Fatal(err)
		}
		return bootedAt
	}
	const uptime = time.Hour + 250*time.Millisecond
	before := time.Now().Add(-uptime)
	stamp := register()
	after := time.Now().Add(-uptime)
	bootedAt, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil || bootedAt.Before(before) || bootedAt.After(after) {
		t.Fatalf("booted_at = %q (%v); want between %s and %s", stamp, err, before, after)
	}
	delete(body, "uptime_seconds")
	if got := register(); got != stamp {
		t.Fatalf("registration without uptime changed booted_at: %q -> %q", stamp, got)
	}
}

func TestAgentRegistrationNamesEveryExecutorTheDaemonHasOnTheNode(t *testing.T) {
	d := newTestDaemon(t, false)
	other := d.token(t, "other-agent", store.RoleNode, "other")
	executor := func(id string) store.Executor {
		return store.Executor{ID: id, Kind: "incus", Attributes: json.RawMessage(`{}`), Enabled: true}
	}
	if status, response := d.call(t, http.MethodPost, "/api/agent/register", other, map[string]any{"node": store.Node{ID: "other", Name: "other", OS: "linux", Architecture: "amd64"},
		"executors": []store.Executor{executor("theirs")}}); status != http.StatusOK {
		t.Fatalf("register other: %d %s", status, response)
	}
	token := d.token(t, "agent", store.RoleNode, "remote")
	register := func(executors ...store.Executor) []string {
		t.Helper()
		status, response := d.call(t, http.MethodPost, "/api/agent/register", token, map[string]any{"node": store.Node{ID: "remote", Name: "remote", OS: "linux", Architecture: "amd64"}, "executors": executors})
		if status != http.StatusOK {
			t.Fatalf("register: %d %s", status, response)
		}
		var answer struct {
			NodeExecutors []string `json:"node_executors"`
		}
		if err := json.Unmarshal([]byte(response), &answer); err != nil {
			t.Fatal(err)
		}
		return answer.NodeExecutors
	}
	if got := register(executor("kept"), executor("removed")); len(got) != 2 || got[0] != "kept" || got[1] != "removed" {
		t.Fatalf("node executors %v", got)
	}
	if got := register(executor("kept")); len(got) != 2 || got[0] != "kept" || got[1] != "removed" {
		t.Fatalf("node executors once one is removed from the agent's config %v: it is still this node's, undeclared", got)
	}
}
