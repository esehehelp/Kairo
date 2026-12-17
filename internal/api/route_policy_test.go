package api

import (
	"context"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"

	"kairo/internal/store"
)

type routeException struct {
	role, why string
}

func routeExceptions() map[string]routeException {
	out := map[string]routeException{
		"GET /health":                        {roleNone, "liveness, answered to anyone"},
		"GET /api/whoami":                    {roleAny, "any token may learn whose it is"},
		"GET /api/control/snapshot":          {roleAdmin, "the whole control state, read only by admins"},
		"GET /api/secrets":                   {roleAdmin, "names and projects of secrets, read only by admins"},
		"POST /api/agent/logs":               {roleNode, "a node appends only the logs of attempts on it (agentLogAppend checks the attempt's node)"},
		"GET /api/agent/sources/{id}/{file}": {roleNode, "a node reads a source snapshot only while a reservation or attempt on it runs the snapshot (agentSourceFile checks)"},
	}
	for _, method := range []string{"GET", "POST", "PUT", "PATCH", "DELETE"} {
		out[method+" "+servicesRoute+"{project}/{name}/{port}/{path...}"] = routeException{roleRead, "forwards to a project's own service, scoped by services:<project>, changing no Kairo state"}
	}
	return out
}

func expectedRole(rt route, agentOps map[string]bool) (string, string, bool) {
	key := rt.method + " " + rt.pattern
	if e, ok := routeExceptions()[key]; ok {
		return e.role, e.why, true
	}
	switch {
	case strings.HasPrefix(rt.pattern, "/api/agent/"):
		if rt.method == http.MethodPost && agentOps[strings.TrimPrefix(rt.pattern, "/api/agent/")] {
			return roleNode, "an agent operation, which checks that what it touches belongs to the caller's node", true
		}
		return "", "an agent route that is no agent operation and has no exception", false
	case strings.HasPrefix(rt.pattern, "/api/worker/"):
		return roleWorker, "an attempt's own route, scoped to its attempt by its token", true
	case rt.method == http.MethodGet || rt.method == http.MethodHead:
		return roleRead, "a read", true
	}
	return roleAdmin, "a change", true
}

func TestEveryRouteHasTheRoleItsPolicyGives(t *testing.T) {
	s := &Server{}
	agentOps := map[string]bool{}
	for _, op := range append(s.agentOps(), s.controllerOps()...) {
		agentOps[op.name] = true
	}
	seen := map[string]bool{}
	for _, rt := range s.routes() {
		key := rt.method + " " + rt.pattern
		if seen[key] {
			t.Errorf("%s routed twice", key)
		}
		seen[key] = true
		want, why, ok := expectedRole(rt, agentOps)
		if !ok || rt.role != want {
			t.Errorf("%s has role %q; its policy (%s) gives %q", key, rt.role, why, want)
		}
	}
	for key := range routeExceptions() {
		if !seen[key] {
			t.Errorf("an exception for %s, which is no route", key)
		}
	}
	if got := slices.Sorted(func(yield func(string) bool) {
		for k := range projectsInBody {
			if !yield(k) {
				return
			}
		}
	}); !slices.Equal(got, []string{"/api/data/imports", "/api/executions", "/api/projects", "/api/sources"}) {
		t.Errorf("routes whose handler checks the project in the body: %v; each needs a test that a token of another project is refused", got)
	}
}

var routeParam = regexp.MustCompile(`\{([a-z]+)(\.\.\.)?\}`)

func routePath(pattern string, values map[string]string) string {
	return routeParam.ReplaceAllStringFunc(pattern, func(m string) string {
		name := routeParam.FindStringSubmatch(m)[1]
		if v, ok := values[name]; ok {
			return v
		}
		return "x"
	})
}

func TestATokenScopedToAProjectChangesNoOtherProjectAndNothingClusterWide(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := context.Background()
	scopes := []string{"projects:mine", "services:mine"}
	_, scoped, err := d.store.CreateAPITokenScoped(ctx, "mine-only", store.RoleAdmin, "", "", &scopes)
	if err != nil {
		t.Fatal(err)
	}
	theirs, err := d.store.EnsureScopePath(ctx, store.ScopePath{Project: "theirs", Queue: "q", Task: "t"})
	if err != nil {
		t.Fatal(err)
	}
	execution, _, err := d.store.SubmitExecution(ctx, store.ExecutionSpec{ClientRequestID: "theirs", Scope: store.ScopePath{Project: "theirs", Queue: "q", Task: "t"}, Argv: []string{"run"}, CWD: "."})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]string{
		"/api/executions/{id}/withdraw": execution.ID,
		"/api/scopes/{id}/pause":        theirs.Project.ID,
		"/api/scopes/{id}/resume":       theirs.Project.ID,
	}
	for route := range projectsByID {
		if byID[route] == "" {
			t.Fatalf("%s resolves a project by id, and this test has no id of another project for it", route)
		}
	}
	for _, rt := range d.api.routes() {
		services := strings.HasPrefix(rt.pattern, servicesRoute)
		if rt.role != roleAdmin && !services || projectsInBody[rt.pattern] {
			continue
		}
		values := map[string]string{"project": "theirs"}
		if id := byID[rt.pattern]; id != "" {
			values["id"] = id
		}
		status, body := d.call(t, rt.method, routePath(rt.pattern, values), scoped, nil)
		if status != http.StatusForbidden || !strings.Contains(string(body), "may not") {
			t.Errorf("%s %s with a token of project mine: %d %s, want it refused", rt.method, rt.pattern, status, body)
		}
	}
	submit := submitBody("theirs-by-body")
	submit["project"] = "theirs"
	if status, body := d.call(t, http.MethodPost, "/api/executions", scoped, submit); status != http.StatusForbidden || !strings.Contains(string(body), "may not") {
		t.Errorf("submitting to project theirs with a token of project mine: %d %s", status, body)
	}
}
