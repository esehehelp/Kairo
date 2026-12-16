package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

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

func agentSays(headers map[string]string) map[string]string {
	out := map[string]string{"X-Kairo-Harness": "claude", "X-Kairo-Model": "claude-opus-5-5", "X-Kairo-Effort": "max", "X-Kairo-Session": "sess-0"}
	for k, v := range headers {
		out[k] = v
	}
	return out
}

func TestAnAgentsChangeNeedsItsHarnessModelEffortAndSession(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	if err := d.store.UpsertNode(ctx, store.Node{ID: "n1", Name: "n1", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	_, agent, err := d.store.CreateAPITokenFor(ctx, "claude-test", store.RoleAdmin, "", "owner")
	if err != nil {
		t.Fatal(err)
	}
	quarantine := func(token string, headers map[string]string) (int, string) {
		t.Helper()
		status, body := d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", token, headers, nil)
		d.callWith(t, http.MethodDelete, "/api/nodes/n1/quarantine", d.admin, nil, nil)
		return status, string(body)
	}
	unnamed := agentSays(map[string]string{"X-Kairo-Reason": "disk"})
	delete(unnamed, "X-Kairo-Harness")
	if status, body := quarantine(agent, unnamed); status != http.StatusPreconditionRequired || !strings.Contains(body, "agent_unnamed") || !strings.Contains(body, "its harness (the X-Kairo-Harness header; kairo sends KAIRO_HARNESS") || strings.Contains(body, "its model (the") {
		t.Fatalf("an agent token's change with no harness: %d %s", status, body)
	}
	if status, body := quarantine(agent, agentSays(map[string]string{"X-Kairo-Reason": "disk", "X-Kairo-Model": " "})); status != http.StatusPreconditionRequired || !strings.Contains(body, "its model (the X-Kairo-Model header; kairo sends KAIRO_MODEL)") {
		t.Fatalf("an agent token's change with a blank model: %d %s", status, body)
	}
	if status, body := quarantine(agent, agentSays(map[string]string{"X-Kairo-Reason": "disk", "X-Kairo-Effort": "NULL", "X-Kairo-Session": "undefined"})); status != http.StatusPreconditionRequired || !strings.Contains(body, "its effort (the") || !strings.Contains(body, "its session (the") {
		t.Fatalf("an agent token's change with null for its effort and session: %d %s", status, body)
	}
	if status, body := quarantine(agent, agentSays(map[string]string{"X-Kairo-Reason": "disk", "X-Kairo-Model": strings.Repeat("m", 1025)})); status != http.StatusBadRequest || !strings.Contains(body, "audit_text") {
		t.Fatalf("an agent token's change with a model of more than 1 KiB: %d %s", status, body)
	}
	if status, body := quarantine(agent, agentSays(map[string]string{"X-Kairo-Reason": "disk", "X-Kairo-Harness": "pi", "X-Kairo-Model": "gpt-6.3-astra", "X-Kairo-Effort": "high", "X-Kairo-Session": "s-agent"})); status != http.StatusAccepted {
		t.Fatalf("an agent token's change saying who it is: %d %s", status, body)
	}
	agy := base64.RawURLEncoding.EncodeToString([]byte(`{"pid":11,"root":{"pid":7,"name":"agy.exe.1796951943112468100.old","identity":"pid:7:start:1"},"root_kind":"agent","chain":[]}`))
	if status, body := quarantine(d.admin, map[string]string{"X-Kairo-Caller": agy, "X-Kairo-Reason": "serve the model", "X-Kairo-Model": "gemini-4-neon"}); status != http.StatusPreconditionRequired || !strings.Contains(body, "agent_unnamed") ||
		!strings.Contains(body, "its effort (the X-Kairo-Effort header; kairo sends KAIRO_EFFORT), its session (the X-Kairo-Session header; kairo sends KAIRO_SESSION)") || strings.Contains(body, "its harness (the") {
		t.Fatalf("a change an agent made with a person's token and no effort or session: %d %s", status, body)
	}
	if status, body := quarantine(d.admin, map[string]string{"X-Kairo-Caller": agy, "X-Kairo-Model": "gemini-4-neon"}); status != http.StatusPreconditionRequired || !strings.Contains(body, "reason_needed") || !strings.Contains(body, "a reason (the X-Kairo-Reason header") || !strings.Contains(body, "its session") {
		t.Fatalf("a change an agent made with no reason: %d %s", status, body)
	}
	if status, body := quarantine(d.admin, map[string]string{"X-Kairo-Caller": agy, "X-Kairo-Reason": "serve the model", "X-Kairo-Harness": "pi", "X-Kairo-Model": "gemini-4-neon", "X-Kairo-Effort": "high", "X-Kairo-Session": "conv-1"}); status != http.StatusAccepted {
		t.Fatalf("a change an agent made saying who it is: %d %s", status, body)
	}
	terminal := base64.RawURLEncoding.EncodeToString([]byte(`{"pid":11,"root":{"pid":5,"name":"pwsh.exe","identity":"x"},"root_kind":"terminal","host":"WindowsTerminal.exe","chain":[]}`))
	if status, body := quarantine(d.admin, map[string]string{"X-Kairo-Caller": terminal}); status != http.StatusAccepted {
		t.Fatalf("a person's change from a terminal: %d %s", status, body)
	}
	entries, err := d.store.ListAudit(ctx, store.AuditFilter{Since: time.Now().Add(-time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	var changes []store.AuditEntry
	for _, e := range entries {
		if e.Method == http.MethodPost {
			changes = append([]store.AuditEntry{e}, changes...)
		}
	}
	text := func(v *string) string {
		if v == nil {
			return "<nil>"
		}
		return *v
	}
	got := make([]string, len(changes))
	for i, e := range changes {
		got[i] = fmt.Sprintf("%d %s %s %s %s", e.Status, text(e.Harness), text(e.Model), text(e.Effort), text(e.Session))
	}
	want := []string{
		"428 <nil> claude-opus-5-5 max sess-0",
		"428 claude <nil> max sess-0",
		"428 claude claude-opus-5-5 <nil> <nil>",
		"400 claude <nil> max sess-0",
		"202 pi gpt-6.3-astra high s-agent",
		"428 agy gemini-4-neon <nil> <nil>",
		"428 agy gemini-4-neon <nil> <nil>",
		"202 agy gemini-4-neon high conv-1",
		"202 <nil> <nil> <nil> <nil>",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("the changes audited:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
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
	status, body = d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", agent, agentSays(map[string]string{"X-Kairo-Reason": "disk failing on n1", "X-Kairo-Session": "sess-1"}), map[string]string{"actor": "admin", "reason": "disk"})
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

func TestAnAgentsChangeIsRefusedWhenItsAuditCannotBeWrittenOrItsReasonIsNotText(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	for _, id := range []string{"n1", "n2", "n3"} {
		if err := d.store.UpsertNode(ctx, store.Node{ID: id, Name: id, OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	_, agent, err := d.store.CreateAPITokenFor(ctx, "claude-test", store.RoleAdmin, "", "owner")
	if err != nil {
		t.Fatal(err)
	}
	quarantined := func(node string) bool {
		t.Helper()
		qs, err := d.store.ListNodeQuarantines(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range qs {
			if q.NodeID == node {
				return true
			}
		}
		return false
	}
	status, body := d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", agent, map[string]string{"X-Kairo-Reason": "\xff\xfe not text"}, nil)
	if status != http.StatusBadRequest || !bytes.Contains(body, []byte("audit_text")) || quarantined("n1") {
		t.Fatalf("a reason that is not UTF-8: %d %s, quarantined %v", status, body, quarantined("n1"))
	}
	if status, body = d.callWith(t, http.MethodGet, "/api/control/snapshot", agent, nil, nil); status != http.StatusPreconditionRequired {
		t.Fatalf("an agent taking the control snapshot with no reason: %d %s", status, body)
	}
	d.callWith(t, http.MethodGet, "/api/control/snapshot", agent, agentSays(map[string]string{"X-Kairo-Reason": "backup check"}), nil)
	entries, err := d.store.ListAudit(ctx, store.AuditFilter{Since: time.Now().Add(-time.Hour)})
	if err != nil || len(entries) != 3 || entries[0].Route != "/api/control/snapshot" || entries[0].Reason == nil || entries[0].Status == 0 || entries[0].Status == http.StatusPreconditionRequired {
		t.Fatalf("the control snapshot taken: %+v %v", entries, err)
	}
	if refused := entries[2]; refused.Status != http.StatusBadRequest || refused.Route != "/api/nodes/{id}/quarantine" || refused.Reason != nil {
		t.Fatalf("a change refused for a reason that is not text is audited too: %+v", refused)
	}
	db, err := sql.Open("pgx", d.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`ALTER TABLE audit_log RENAME TO audit_log_away`); err != nil {
		t.Fatal(err)
	}
	status, body = d.callWith(t, http.MethodPost, "/api/nodes/n2/quarantine", agent, agentSays(map[string]string{"X-Kairo-Reason": "disk"}), nil)
	if status != http.StatusServiceUnavailable || !bytes.Contains(body, []byte("audit_down")) || quarantined("n2") {
		t.Fatalf("an agent's change with the audit log down: %d %s, quarantined %v", status, body, quarantined("n2"))
	}
	if status, body = d.callWith(t, http.MethodPost, "/api/nodes/n3/quarantine", d.admin, nil, nil); status != http.StatusAccepted || !quarantined("n3") {
		t.Fatalf("a person's change with the audit log down: %d %s", status, body)
	}
	if _, err := db.Exec(`ALTER TABLE audit_log_away RENAME TO audit_log`); err != nil {
		t.Fatal(err)
	}
}

func TestTheOutcomeOfAChangeLongerThanTheAuditWriteTimeIsRecorded(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	saved := auditWriteFor
	auditWriteFor = 300 * time.Millisecond
	t.Cleanup(func() { auditWriteFor = saved })
	s := &Server{Store: d.store}
	slow := s.audited("POST /api/slow/{id}", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(600 * time.Millisecond)
		w.WriteHeader(http.StatusAccepted)
	})
	owner := "owner"
	r := httptest.NewRequest(http.MethodPost, "/api/slow/x", nil)
	for k, v := range agentSays(map[string]string{reasonHeader: "slow change"}) {
		r.Header.Set(k, v)
	}
	r.URL.Path = "/api/slow/\xff"
	r = r.WithContext(context.WithValue(r.Context(), principalKey{}, Principal{Role: roleAdmin, Name: "claude-test", Kind: store.TokenAgent, OnBehalfOf: owner}))
	w := httptest.NewRecorder()
	slow(w, r)
	if w.Code != http.StatusAccepted {
		t.Fatalf("the slow change: %d %s", w.Code, w.Body)
	}
	entries, err := d.store.ListAudit(ctx, store.AuditFilter{Since: time.Now().Add(-time.Hour)})
	if err != nil || len(entries) != 1 || entries[0].Status != http.StatusAccepted || entries[0].Path != "/api/slow/\uFFFD" {
		t.Fatalf("a change longer than the audit write time: %+v %v", entries, err)
	}
}

func TestAChangeWhoseHandlerPanicsIsAuditedAsFailedAndARequestsOwnMethodIsWritten(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	s := &Server{Store: d.store}
	agentPrincipal := Principal{Role: roleAdmin, Name: "claude-test", Kind: store.TokenAgent, OnBehalfOf: "owner"}
	request := func(method, path string) *http.Request {
		r := httptest.NewRequest(method, path, nil)
		for k, v := range agentSays(map[string]string{reasonHeader: "check the audit"}) {
			r.Header.Set(k, v)
		}
		return r.WithContext(context.WithValue(r.Context(), principalKey{}, agentPrincipal))
	}
	boom := s.audited("POST /api/boom/{id}", func(http.ResponseWriter, *http.Request) { panic("boom") })
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the handler's panic was swallowed")
			}
		}()
		boom(httptest.NewRecorder(), request(http.MethodPost, "/api/boom/x"))
	}()
	snapshot := s.audited("GET /api/control/snapshot", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	snapshot(httptest.NewRecorder(), request(http.MethodHead, "/api/control/snapshot"))
	entries, err := d.store.ListAudit(ctx, store.AuditFilter{Since: time.Now().Add(-time.Hour)})
	if err != nil || len(entries) != 2 {
		t.Fatalf("audit %+v %v", entries, err)
	}
	if panicked := entries[1]; panicked.Route != "/api/boom/{id}" || panicked.Status != http.StatusInternalServerError {
		t.Fatalf("a change whose handler panicked: %+v", panicked)
	}
	if head := entries[0]; head.Method != http.MethodHead || head.Route != "/api/control/snapshot" || head.Status != http.StatusOK {
		t.Fatalf("a HEAD request on a GET route: %+v", head)
	}
}

func TestTheCallersProcessChainIsWrittenWithTheChange(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	if err := d.store.UpsertNode(ctx, store.Node{ID: "n1", Name: "n1", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	caller := `{"pid":11,"root":{"pid":7,"name":"agy.exe","identity":"pid:7:start:1"},"root_kind":"agent","chain":[{"pid":11,"name":"kairo.exe","identity":"pid:11:start:2"}]}`
	stamp := base64.RawURLEncoding.EncodeToString([]byte(caller))
	if status, body := d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", d.admin, map[string]string{"X-Kairo-Caller": stamp}, nil); status != http.StatusPreconditionRequired {
		t.Fatalf("a change made by an agent, its token a person's, with no reason: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", d.admin, agentSays(map[string]string{"X-Kairo-Caller": stamp, "X-Kairo-Reason": "disk"}), map[string]string{"actor": "someone"}); status != http.StatusAccepted {
		t.Fatalf("a change with its caller: %d %s", status, body)
	}
	quarantines, err := d.store.ListNodeQuarantines(ctx)
	if err != nil || len(quarantines) != 1 || !strings.HasSuffix(quarantines[0].Actor, " (agy)") || quarantines[0].Actor == "someone" {
		t.Fatalf("the actor of a change an agent made: %+v %v", quarantines, err)
	}
	if status, body := d.callWith(t, http.MethodDelete, "/api/nodes/n1/quarantine", d.admin, map[string]string{"X-Kairo-Caller": "not base64 %%%"}, nil); status >= 400 {
		t.Fatalf("a change with an unreadable caller is still taken: %d %s", status, body)
	}
	entries, err := d.store.ListAudit(ctx, store.AuditFilter{Since: time.Now().Add(-time.Hour)})
	if err != nil || len(entries) != 3 {
		t.Fatalf("audit %+v %v", entries, err)
	}
	if entries[0].Caller != nil {
		t.Fatalf("an unreadable caller was written: %s", entries[0].Caller)
	}
	person := base64.RawURLEncoding.EncodeToString([]byte(`{"pid":11,"root":{"pid":5,"name":"pwsh.exe","identity":"x"},"root_kind":"terminal","host":"WindowsTerminal.exe","chain":[]}`))
	if status, body := d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", d.admin, map[string]string{"X-Kairo-Caller": person}, nil); status == http.StatusPreconditionRequired {
		t.Fatalf("a person's change from a terminal asked for a reason: %d %s", status, body)
	}
	var got struct {
		Root struct {
			Name string `json:"name"`
			PID  int    `json:"pid"`
		} `json:"root"`
	}
	if err := json.Unmarshal(entries[1].Caller, &got); err != nil || got.Root.Name != "agy.exe" || got.Root.PID != 7 {
		t.Fatalf("the caller written: %s %v", entries[1].Caller, err)
	}
}

func TestACallerThatIsNotUTF8TextIsStillWrittenWithItsChange(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	if err := d.store.UpsertNode(ctx, store.Node{ID: "n1", Name: "n1", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	stamp := base64.RawURLEncoding.EncodeToString([]byte("{\"pid\":1,\"x\":\"\xff\"}"))
	if status, body := d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", d.admin, map[string]string{"X-Kairo-Caller": stamp}, nil); status != http.StatusAccepted {
		t.Fatalf("a change with a caller that is not UTF-8: %d %s", status, body)
	}
	entries, err := d.store.ListAudit(ctx, store.AuditFilter{Since: time.Now().Add(-time.Hour)})
	if err != nil || len(entries) != 1 || entries[0].Caller == nil {
		t.Fatalf("the change and its caller written: %+v %v", entries, err)
	}
}
