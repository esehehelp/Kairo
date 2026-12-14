package api

import (
	"bytes"
	"context"
	"net/http"
	"testing"

	"kairo/internal/store"
)

func TestATokensScopesBoundWhatItMayChangeAndWhichServicesItReaches(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	if err := d.store.UpsertNode(ctx, store.Node{ID: "n1", Name: "n1", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	scoped := func(name, role string, scopes ...string) string {
		t.Helper()
		list := append([]string{}, scopes...)
		_, token, err := d.store.CreateAPITokenScoped(ctx, name, role, "", "", &list)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	reader := d.token(t, "reader", store.RoleRead, "")
	serviceReader := scoped("service-reader", store.RoleRead, "services:neo")
	neo := scoped("neo-only", store.RoleAdmin, "projects:neo", "services:neo")
	ops := scoped("ops", store.RoleAdmin, "cluster")

	service := "/api/services/neo-dash/web/8000/index.html"
	if status, body := d.callWith(t, http.MethodGet, service, reader, nil, nil); status != http.StatusForbidden || !bytes.Contains(body, []byte("may not reach the services of project")) {
		t.Fatalf("a read token with no scope reaching a service: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodGet, service, serviceReader, nil, nil); status == http.StatusForbidden {
		t.Fatalf("a read token with services:neo reaching neo-dash's service: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/services/other/web/8000/run", neo, nil, nil); status != http.StatusForbidden {
		t.Fatalf("services:neo reaching another project's service: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodGet, service, d.admin, nil, nil); status == http.StatusForbidden {
		t.Fatalf("an admin token with no scope reaching a service: %d %s", status, body)
	}

	if status, body := d.callWith(t, http.MethodPost, "/api/projects/other/tasks/t/cancel", neo, nil, nil); status != http.StatusForbidden || !bytes.Contains(body, []byte(`may not change project \"other\"`)) {
		t.Fatalf("projects:neo cancelling another project's task: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/projects/neo-train/tasks/t/cancel", neo, nil, nil); status == http.StatusForbidden {
		t.Fatalf("projects:neo cancelling a task of neo-train, of its family: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/projects/neon/tasks/t/cancel", neo, nil, nil); status != http.StatusForbidden {
		t.Fatalf("projects:neo cancelling a task of neon, not of its family: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/executions", neo, nil, map[string]any{"project": "other", "argv": []string{"true"}}); status != http.StatusForbidden {
		t.Fatalf("projects:neo submitting to another project: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/executions", neo, nil, map[string]any{"project": "neo", "argv": []string{"true"}}); status == http.StatusForbidden {
		t.Fatalf("projects:neo submitting to neo: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/projects/neo/merge", neo, nil, map[string]any{"into": "other", "dry_run": true}); status != http.StatusForbidden || !bytes.Contains(body, []byte(`may not change project \"other\"`)) {
		t.Fatalf("projects:neo merging neo into another project: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/scopes/scp_none/pause", d.admin, nil, map[string]any{"request_id": "r1"}); status == http.StatusForbidden {
		t.Fatalf("an admin token with no scope pausing: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", neo, nil, nil); status != http.StatusForbidden || !bytes.Contains(body, []byte("may not make cluster-wide changes")) {
		t.Fatalf("projects:neo quarantining a node: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/projects/neo/tasks/t/cancel", ops, nil, nil); status != http.StatusForbidden {
		t.Fatalf("cluster cancelling a project's task: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodPost, "/api/nodes/n1/quarantine", ops, nil, nil); status != http.StatusAccepted {
		t.Fatalf("cluster quarantining a node: %d %s", status, body)
	}
	if status, body := d.callWith(t, http.MethodGet, "/api/whoami", neo, nil, nil); status != http.StatusOK || !bytes.Contains(body, []byte(`"scopes":["projects:neo","services:neo"]`)) {
		t.Fatalf("whoami of a scoped token: %d %s", status, body)
	}
	if status, _ := d.callWith(t, http.MethodGet, "/api/sources", neo, nil, nil); status != http.StatusOK {
		t.Fatalf("a scoped token reading: %d", status)
	}
	if status, body := d.callWith(t, http.MethodGet, "/api/control/snapshot", neo, nil, nil); status != http.StatusForbidden {
		t.Fatalf("projects:neo taking the control snapshot, the whole database: %d %.200s", status, body)
	}
	entries, err := d.store.ListAudit(ctx, store.AuditFilter{Principal: "neo-only"})
	if err != nil {
		t.Fatal(err)
	}
	refused := 0
	for _, e := range entries {
		if e.Status == http.StatusForbidden {
			refused++
		}
	}
	if refused < 4 {
		t.Fatalf("refusals by scope audited %d times: %+v", refused, entries)
	}
}
