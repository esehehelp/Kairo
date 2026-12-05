package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"kairo/internal/executor"
	"kairo/internal/pgtest"
	"kairo/internal/store"
)

func TestAServiceATaskPublishesIsReachedThroughTheDaemon(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	_, admin, err := st.CreateAPIToken(ctx, "operator", store.RoleAdmin, "")
	if err != nil {
		t.Fatal(err)
	}
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fmt.Fprintf(w, "%s %s %s %s auth=%q", r.Method, r.URL.Path, r.URL.RawQuery, body, r.Header.Get("Authorization"))
	}))
	t.Cleanup(service.Close)
	_, portText, _ := net.SplitHostPort(strings.TrimPrefix(service.URL, "http://"))
	hostPort, _ := strconv.Atoi(portText)
	packs := httptest.NewTLSServer(&executor.PackServer{Store: st, NodeID: "node"})
	t.Cleanup(packs.Close)
	daemon := httptest.NewServer((&Server{Store: st, LogDirectory: t.TempDir(), SourceDirectory: t.TempDir(), ServiceTransport: packs.Client().Transport}).Handler())
	t.Cleanup(daemon.Close)

	if err := st.UpsertNode(ctx, store.Node{ID: "node", Name: "node", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	attributes, _ := json.Marshal(map[string]string{"pack_addr": strings.TrimPrefix(packs.URL, "https://"), store.ContainerRuntimeAttribute: "incus"})
	if err := st.UpsertExecutor(ctx, store.Executor{ID: "executor", NodeID: "node", Kind: "local", Attributes: attributes, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareScratch(t, st, "node", "executor")
	if _, _, err := st.SubmitExecution(ctx, store.ExecutionSpec{ClientRequestID: "serve", Scope: store.ScopePath{Project: "p", Queue: "q", Task: "serve"}, Argv: []string{"serve"}, CWD: ".",
		ExecutorSelector: json.RawMessage(`{"labels":{}}`), Image: testImage, Ports: []store.Port{{Container: 8300, Host: hostPort}}}); err != nil {
		t.Fatal(err)
	}
	reservation, err := st.ReserveNext(ctx, "executor")
	if err != nil || reservation == nil {
		t.Fatalf("reserve: %+v %v", reservation, err)
	}
	if err = st.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
		t.Fatal(err)
	}
	launch, err := st.AuthorizeLaunch(ctx, reservation)
	if err != nil {
		t.Fatal(err)
	}
	if err = st.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
		t.Fatal(err)
	}

	serviceAuth := ""
	call := func(method, path, token, body string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(method, daemon.URL+path, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if serviceAuth != "" {
			req.Header.Set(executor.ServiceAuthorizationHeader, serviceAuth)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		got, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(got)
	}
	for i := 0; i < 2; i++ {
		status, body := call(http.MethodPost, "/api/services/p/serve/8300/v1/chat/completions?stream=1", admin, `{"q":1}`)
		if status != http.StatusOK || body != `POST /v1/chat/completions stream=1 {"q":1} auth=""` {
			t.Fatalf("call %d: %d %s", i, status, body)
		}
	}
	serviceAuth = "Bearer the-service-key"
	if status, body := call(http.MethodGet, "/api/services/p/serve/8300/", admin, ""); status != http.StatusOK || body != `GET /   auth="Bearer the-service-key"` {
		t.Fatalf("the service's own authorization: %d %s", status, body)
	}
	serviceAuth = ""
	if status, _ := call(http.MethodGet, "/api/services/p/serve/8300/", "", ""); status != http.StatusUnauthorized {
		t.Fatalf("without a token: %d", status)
	}
	if status, body := call(http.MethodGet, "/api/services/p/serve/9999/", admin, ""); status != http.StatusNotFound || !strings.Contains(body, "publishes no port 9999") {
		t.Fatalf("another port: %d %s", status, body)
	}
	forged, _ := http.NewRequest(http.MethodGet, packs.URL+"/services/"+launch.Attempt.ID+"/"+portText+"/", nil)
	forged.Header.Set("Authorization", "Bearer kairo_service_forged")
	res, err := packs.Client().Do(forged)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("a forged grant at the agent: %d", res.StatusCode)
	}
}
