package api

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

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
		if strings.HasPrefix(r.URL.Path, "/files/") {
			fmt.Fprint(w, r.URL.EscapedPath())
			return
		}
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
	if status, body := call(http.MethodGet, "/api/services/p/serve/8300/files/a%2Fb/c%20d", admin, ""); status != http.StatusOK || body != "/files/a%2Fb/c%20d" {
		t.Fatalf("an encoded slash through the daemon and the agent: %d %s", status, body)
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
	if status, body := call(http.MethodGet, "/api/services/p/missing/8300/", admin, ""); status != http.StatusNotFound || !strings.Contains(body, "has no running attempt") {
		t.Fatalf("an unknown name: %d %s", status, body)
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

func TestAServiceItsTasksDeclareIsReachedAtTheLeastBusyOfTheirRunningAttempts(t *testing.T) {
	d := newTestDaemon(t, false)
	ctx := t.Context()
	type replica struct {
		port    int
		arrived chan struct{}
		release chan struct{}
	}
	replicas := map[string]*replica{}
	for _, name := range []string{"r0", "r1"} {
		r := &replica{arrived: make(chan struct{}, 8), release: make(chan struct{})}
		service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Query().Get("hold") != "" {
				r.arrived <- struct{}{}
				<-r.release
			}
			fmt.Fprintf(w, "%s %s auth=%q kairo=%q", name, req.URL.Path, req.Header.Get("Authorization"), req.Header.Get(KairoAuthorizationHeader))
		}))
		t.Cleanup(service.Close)
		_, portText, _ := net.SplitHostPort(strings.TrimPrefix(service.URL, "http://"))
		r.port, _ = strconv.Atoi(portText)
		replicas[name] = r
	}
	packs := httptest.NewTLSServer(&executor.PackServer{Store: d.store, NodeID: "node"})
	t.Cleanup(packs.Close)
	daemon := httptest.NewServer((&Server{Store: d.store, LogDirectory: t.TempDir(), SourceDirectory: t.TempDir(), ServiceTransport: packs.Client().Transport}).Handler())
	t.Cleanup(daemon.Close)

	body := projectBody("serve")
	template := body["tasks"].([]any)[0].(map[string]any)
	var tasks []any
	for _, name := range []string{"r0", "r1"} {
		task := maps.Clone(template)
		execution := maps.Clone(template["execution"].(map[string]any))
		execution["dns"] = "qwen"
		execution["ports"] = []any{map[string]any{"container": 8080, "host": replicas[name].port}}
		task["name"], task["execution"] = name, execution
		tasks = append(tasks, task)
	}
	body["tasks"] = tasks
	if status, raw := d.call(t, http.MethodPost, "/api/projects", d.admin, body); status != http.StatusCreated {
		t.Fatalf("apply: %d %s", status, raw)
	}
	if err := d.store.ReconcileProjectTasks(ctx); err != nil {
		t.Fatal(err)
	}

	call := func(path string, headers map[string]string) (int, http.Header, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, daemon.URL+path, nil)
		req.Header.Set("Authorization", "Bearer "+d.admin)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Error(err)
			return 0, nil, ""
		}
		defer res.Body.Close()
		got, _ := io.ReadAll(res.Body)
		return res.StatusCode, res.Header, string(got)
	}
	unavailable := func(when, reason, retry string) {
		t.Helper()
		status, header, raw := call("/api/services/example-app/qwen/8080/", nil)
		var body struct {
			Code   string `json:"code"`
			Reason string `json:"reason"`
			Task   string `json:"task"`
		}
		if status != http.StatusServiceUnavailable || json.Unmarshal([]byte(raw), &body) != nil || body.Code != "service_unavailable" || body.Reason != reason || header.Get("Retry-After") != retry {
			t.Fatalf("%s: %d %v %s", when, status, header, raw)
		}
	}
	unavailable("before either is placed", store.ServiceQueued, "30")

	if err := d.store.UpsertNode(ctx, store.Node{ID: "node", Name: "node", OS: "linux", Architecture: "amd64", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	attributes, _ := json.Marshal(map[string]string{"pack_addr": strings.TrimPrefix(packs.URL, "https://"), store.ContainerRuntimeAttribute: "incus"})
	if err := d.store.UpsertExecutor(ctx, store.Executor{ID: "executor", NodeID: "node", Kind: "incus", Attributes: attributes, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	declareScratch(t, d.store, "node", "executor")
	var reservations []*store.Reservation
	for range 2 {
		reservation, err := d.store.ReserveNext(ctx, "executor")
		if err != nil || reservation == nil {
			t.Fatalf("reserve: %+v %v", reservation, err)
		}
		reservations = append(reservations, reservation)
	}
	unavailable("while both are reserved", store.ServiceStarting, "5")
	for _, reservation := range reservations {
		if err := d.store.MarkLeasePrepared(ctx, reservation.Lease.ID, reservation.Lease.CoordinationEpoch); err != nil {
			t.Fatal(err)
		}
		launch, err := d.store.AuthorizeLaunch(ctx, reservation)
		if err != nil {
			t.Fatal(err)
		}
		if err = d.store.ActivateLaunch(ctx, launch.Attempt.ID, launch.Lease.ID, launch.Lease.CoordinationEpoch, launch.AuthorizationToken, 100, "launcher:100"); err != nil {
			t.Fatal(err)
		}
	}

	held := make(chan string, 2)
	hold := func() {
		go func() {
			_, _, got := call("/api/services/example-app/qwen/8080/v1/chat?hold=1", nil)
			held <- strings.Fields(got + " ?")[0]
		}()
	}
	first := ""
	hold()
	select {
	case <-replicas["r0"].arrived:
		first = "r0"
	case <-replicas["r1"].arrived:
		first = "r1"
	case <-time.After(10 * time.Second):
		t.Fatal("the first request reached neither replica")
	}
	other := map[string]string{"r0": "r1", "r1": "r0"}[first]
	hold()
	select {
	case <-replicas[other].arrived:
	case <-replicas[first].arrived:
		t.Fatalf("a second request went to the busy %s", first)
	case <-time.After(10 * time.Second):
		t.Fatal("the second request reached neither replica")
	}
	close(replicas["r0"].release)
	close(replicas["r1"].release)
	if got := []string{<-held, <-held}; !(got[0] == "r0" && got[1] == "r1" || got[0] == "r1" && got[1] == "r0") {
		t.Fatalf("the held requests were answered by %v", got)
	}

	if status, _, got := call("/api/services/example-app/r1/8080/x", nil); status != http.StatusOK || got != `r1 /x auth="" kairo=""` {
		t.Fatalf("by the task's name: %d %s", status, got)
	}
	status, _, got := call("/api/services/example-app/r0/8080/v1/models", map[string]string{KairoAuthorizationHeader: "Bearer " + d.admin, "Authorization": "Bearer the-service-key"})
	if status != http.StatusOK || got != `r0 /v1/models auth="Bearer the-service-key" kairo=""` {
		t.Fatalf("with Kairo's token in %s: %d %s", KairoAuthorizationHeader, status, got)
	}
	if status, _, got := call("/api/services/example-app/r0/8080/", map[string]string{KairoAuthorizationHeader: "Bearer " + d.admin}); status != http.StatusOK || got != `r0 / auth="" kairo=""` {
		t.Fatalf("Kairo's token in both headers reached the service: %d %s", status, got)
	}
	if status, _, got := call("/api/services/example-app/r0/8080/", map[string]string{KairoAuthorizationHeader: "Bearer kairo_forged", "Authorization": "Bearer " + d.admin}); status != http.StatusUnauthorized {
		t.Fatalf("a wrong token in %s: %d %s", KairoAuthorizationHeader, status, got)
	}
}

func TestTheServiceTransportBoundsATLSHandshake(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ca"}, NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{ServiceCA: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
	rt, err := s.serviceTransport()
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := rt.(*http.Transport)
	if !ok || transport.TLSHandshakeTimeout != 10*time.Second || transport.ResponseHeaderTimeout != 0 || transport.Proxy != nil {
		t.Fatalf("the service transport: %+v", rt)
	}
}
