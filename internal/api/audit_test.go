package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"kairo/internal/store"
)

func (d *testDaemon) callWith(t *testing.T, method, path, token string, headers map[string]string, body any) (int, []byte) {
	t.Helper()
	var encoded []byte
	if body != nil {
		var err error
		if encoded, err = json.Marshal(body); err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequest(method, d.server.URL+path, bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	payload, _ := io.ReadAll(response.Body)
	return response.StatusCode, payload
}

func TestAnAgentsChangeNeedsAReasonAndEveryChangeIsAudited(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	for _, id := range []string{"n1", "n2"} {
		if err := d.store.UpsertNode(ctx, store.Node{ID: id, Name: id, OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	_, agent, err := d.store.CreateAPITokenFor(ctx, "claude-test", store.RoleAdmin, "", "owner")
	if err != nil {
		t.Fatal(err)
	}
	reader := d.token(t, "reader", store.RoleRead, "")
	status, body := d.callWith(t, http.MethodGet, "/api/whoami", agent, nil, nil)
	if status != http.StatusOK || !bytes.Contains(body, []byte(`"kind":"agent"`)) || !bytes.Contains(body, []byte(`"on_behalf_of":"owner"`)) {
		t.Fatalf("whoami of an agent token: %d %s", status, body)
	}
	status, body = d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", agent, nil, map[string]string{"actor": "admin", "reason": "test"})
	if status != http.StatusPreconditionRequired || !bytes.Contains(body, []byte("reason_needed")) {
		t.Fatalf("an agent's change with no reason: %d %s", status, body)
	}
	status, body = d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", agent, map[string]string{"X-Kairo-Reason": "disk failing on n1", "X-Kairo-Session": "sess-1"}, map[string]string{"actor": "admin", "reason": "disk"})
	if status != http.StatusAccepted {
		t.Fatalf("an agent's change with a reason: %d %s", status, body)
	}
	quarantines, err := d.store.ListNodeQuarantines(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var actor string
	for _, q := range quarantines {
		if q.NodeID == "n1" {
			actor = q.Actor
		}
	}
	if actor != "claude-test (agent for owner)" {
		t.Fatalf("the quarantine's actor %q: an agent is named by its token, not by what it says", actor)
	}
	if status, body = d.callWith(t, http.MethodPost, "/api/nodes/n2/quarantine", d.admin, nil, map[string]string{"actor": "alice"}); status != http.StatusAccepted {
		t.Fatalf("a person's change with no reason: %d %s", status, body)
	}
	if status, _ = d.callWith(t, http.MethodGet, "/api/sources", agent, nil, nil); status != http.StatusOK {
		t.Fatalf("an agent's read with no reason: %d", status)
	}
	if status, body = d.callWith(t, http.MethodPost, "/api/services/p/chat/8000/v1/completions", agent, nil, map[string]string{"prompt": "hi"}); status == http.StatusPreconditionRequired {
		t.Fatalf("a call through to a service, which changes nothing in Kairo, refused for a reason: %d %s", status, body)
	}
	status, body = d.callWith(t, http.MethodGet, "/api/audit?since=1h", reader, nil, nil)
	if status != http.StatusOK {
		t.Fatalf("audit: %d %s", status, body)
	}
	var got struct {
		Entries []store.AuditEntry `json:"entries"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Entries) != 3 {
		t.Fatalf("audited %d entries, want the refused change, the agent's change and the person's change, no read: %+v", len(got.Entries), got.Entries)
	}
	person, done, refused := got.Entries[0], got.Entries[1], got.Entries[2]
	if person.Principal == "claude-test" || person.Kind != store.TokenHuman || person.Reason != nil || person.Status != http.StatusAccepted || person.Path != "/api/nodes/n2/quarantine" {
		t.Fatalf("a person's change: %+v", person)
	}
	if done.Principal != "claude-test" || done.Kind != store.TokenAgent || done.OnBehalfOf == nil || *done.OnBehalfOf != "owner" || done.Reason == nil || *done.Reason != "disk failing on n1" ||
		done.Session == nil || *done.Session != "sess-1" || done.Status != http.StatusAccepted || done.Route != "/api/nodes/{id}/quarantine" {
		t.Fatalf("an agent's change: %+v", done)
	}
	if refused.Principal != "claude-test" || refused.Status != http.StatusPreconditionRequired || refused.Reason != nil {
		t.Fatalf("an agent's refused change: %+v", refused)
	}
	status, body = d.callWith(t, http.MethodGet, "/api/audit?since=1h&principal=owner", reader, nil, nil)
	if err := json.Unmarshal(body, &got); status != http.StatusOK || err != nil || len(got.Entries) != 2 {
		t.Fatalf("the changes of the agents acting for owner: %d %d %v", status, len(got.Entries), err)
	}
}
