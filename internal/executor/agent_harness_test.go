package executor_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"kairo/internal/agentclient"
	"kairo/internal/api"
	"kairo/internal/executor"
	"kairo/internal/machine"
	"kairo/internal/orchestration"
	"kairo/internal/pgtest"
	"kairo/internal/provider"
	"kairo/internal/store"
)

type stubGPU struct {
	mu     sync.Mutex
	frozen time.Time
}

func (g *stubGPU) ID() string { return "gpu-provider" }

func (g *stubGPU) freeze(at time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.frozen = at
}

func (g *stubGPU) Observe(context.Context) (provider.Snapshot, error) {
	g.mu.Lock()
	at := g.frozen
	g.mu.Unlock()
	if at.IsZero() {
		at = time.Now().UTC()
	}
	total, free := int64(24<<30), int64(23<<30)
	return provider.Snapshot{
		Resources:    []store.ResourceInstance{{ID: "gpu0", NodeID: "n", ProviderID: "gpu-provider", Kind: "gpu", StableIdentity: "GPU-0", Binding: json.RawMessage(`{"index":0}`), AdminState: "enabled"}},
		Observations: []store.Observation{{ResourceID: "gpu0", ObservedAt: at.Format(time.RFC3339Nano), ValidUntil: time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano), TotalBytes: &total, FreeBytes: &free}},
	}, nil
}

func (g *stubGPU) Prepare(context.Context, store.ResourceInstance) error { return nil }
func (g *stubGPU) Release(context.Context, store.ResourceInstance) error { return nil }

type harness struct {
	t     *testing.T
	ctx   context.Context
	st    *store.Store
	db    *sql.DB
	srv   *httptest.Server
	admin string
	node  string
	gpu   *stubGPU
	log   *harnessLog
}

type harnessLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *harnessLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *harnessLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func harnessDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "kairo-harness-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		var err error
		for until := time.Now().Add(10 * time.Second); ; time.Sleep(100 * time.Millisecond) {
			if err = os.RemoveAll(dir); err == nil || time.Now().After(until) {
				break
			}
		}
		if err != nil {
			t.Errorf("%s not removed: %v", dir, err)
		}
	})
	return dir
}

func waitExited(t *testing.T, what string, pid int) {
	t.Helper()
	for until := time.Now().Add(30 * time.Second); processRunning(pid); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(until) {
			t.Fatalf("%s (pid %d) still runs", what, pid)
		}
	}
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	ctx := context.Background()
	dsn := pgtest.DSN(t)
	st, err := store.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	server := &api.Server{Store: st, LogDirectory: harnessDir(t), SourceDirectory: harnessDir(t)}
	srv := httptest.NewServer(server.Handler())
	t.Cleanup(func() {
		srv.Close()
		db.Close()
		st.Close()
	})
	_, admin, err := st.CreateAPIToken(ctx, "operator", store.RoleAdmin, "")
	if err != nil {
		t.Fatal(err)
	}
	_, node, err := st.CreateAPIToken(ctx, "agent-n", store.RoleNode, "n")
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, ctx: ctx, st: st, db: db, srv: srv, admin: admin, node: node, gpu: &stubGPU{}, log: &harnessLog{}}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the harness agents' log:\n%s", h.log.String())
		}
	})
	return h
}

type agent struct {
	h     *harness
	local *executor.Local
}

func (h *harness) startAgent(logDir string, enabled bool) *agent {
	h.t.Helper()
	logger := slog.New(slog.NewTextHandler(h.log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	client := agentclient.New(h.srv.URL, h.node, nil)
	attrs, _ := json.Marshal(map[string]string{"environment": "harness"})
	executors := []store.Executor{{ID: "e", NodeID: "n", Kind: "local", Attributes: attrs, Enabled: enabled}}
	node := store.Node{ID: "n", Name: "n", OS: runtime.GOOS, Architecture: runtime.GOARCH, Enabled: true}
	records, lost, removed := executor.AdoptableAndLost(logDir, map[string]bool{"e": enabled}, logger)
	absent := executor.ConfirmAbsent(h.ctx, map[string]string{"e": ""}, lost, logger)
	answer, err := client.RegisterAdopting(h.ctx, node, executors, []agentclient.Provider{{ID: "gpu-provider", Kind: "nvidia"}}, executor.Adopted(records), absent)
	if err != nil {
		h.t.Fatal(err)
	}
	executor.ForgetAbsent(logDir, absent)
	executor.StopRemoved(h.ctx, client, logDir, logger, removed, "n", answer.NodeExecutors, answer.NodeAttempts)
	if _, err := h.st.ApplyMachines(h.ctx, machine.Spec{Nodes: []machine.Node{{ID: "n", GPUs: []string{"GPU-0"}}}}, false); err != nil {
		h.t.Fatal(err)
	}
	if !enabled {
		return &agent{h: h}
	}
	local := executor.NewLocal("e", client, logDir, logger)
	local.NodeID = "n"
	local.Attributes = map[string]string{"environment": "harness"}
	local.APIURL = h.srv.URL
	local.Providers = map[string]provider.Provider{"gpu-provider": h.gpu}
	local.ObservationInterval = time.Millisecond
	local.Adopt(records, answer.Adopted)
	local.StopLost(lost, absent)
	return &agent{h: h, local: local}
}

func (a *agent) tick() {
	a.h.t.Helper()
	if err := a.local.TickForTest(a.h.ctx); err != nil {
		a.h.t.Fatal(err)
	}
}

func (h *harness) until(what string, a *agent, done func() bool) {
	h.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if a != nil {
			a.tick()
		}
		if err := h.st.ReconcileProjectTasks(h.ctx); err != nil {
			h.t.Fatal(err)
		}
		if done() {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("%s did not happen", what)
		}
	}
}

func (h *harness) project(args ...string) {
	h.t.Helper()
	argv := "'" + os.Args[0] + "'"
	for _, a := range args {
		argv += ", '" + a + "'"
	}
	parsed, err := orchestration.Parse([]byte(`schema_version = 1
[project]
name = "harness"
[[tasks]]
name = "train"
queue = "q"
depends_on = []
policy = "RunToCompletion@v1"
[tasks.execution]
schema_version = 2
argv = [` + argv + `]
cwd = '` + harnessDir(h.t) + `'
checkpointable = true
preemptible = true
[tasks.execution.executor]
labels = { environment = "harness" }
[[tasks.execution.exclusive]]
kind = "gpu"
count = 1
`))
	if err != nil {
		h.t.Fatal(err)
	}
	if _, err = h.st.ApplyProject(h.ctx, parsed); err != nil {
		h.t.Fatal(err)
	}
	if err = h.st.ReconcileProjectTasks(h.ctx); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) waitAttemptsExited() {
	h.t.Helper()
	for _, a := range h.attempts() {
		if a.PID != nil {
			waitExited(h.t, "the launcher of attempt "+a.ID, *a.PID)
		}
	}
}

func (h *harness) attempts() []store.AttemptView {
	h.t.Helper()
	attempts, err := h.st.ListAttempts(h.ctx, store.AttemptFilter{})
	if err != nil {
		h.t.Fatal(err)
	}
	return attempts
}

func (h *harness) attemptIn(state string) *store.AttemptView {
	for _, a := range h.attempts() {
		if a.State == state {
			return &a
		}
	}
	return nil
}

func (h *harness) continuations() int {
	h.t.Helper()
	var n int
	if err := h.db.QueryRow(`SELECT COUNT(*) FROM execution_requests WHERE input_continuation_ref IS NOT NULL`).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

func (h *harness) post(path string, body any) (int, string) {
	h.t.Helper()
	payload, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, h.srv.URL+path, bytes.NewReader(payload))
	req.Header.Set("Authorization", "Bearer "+h.admin)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

func (h *harness) agentGone() {
	h.t.Helper()
	if _, err := h.db.Exec(`UPDATE executors SET last_seen_at=$1`, time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)); err != nil {
		h.t.Fatal(err)
	}
}

func suspend(t *testing.T, h *harness, attemptID string) {
	t.Helper()
	if _, err := h.st.EnqueueSuspend(h.ctx, attemptID, "scope_pause", "harness"); err != nil {
		t.Fatal(err)
	}
}

func TestAnAgentSuspendsARunAndItsContinuationRunsToTheEnd(t *testing.T) {
	h := newHarness(t)
	a := h.startAgent(harnessDir(t), true)
	h.project("__test-harness-worker")
	var first *store.AttemptView
	h.until("the run's launch", a, func() bool { first = h.attemptIn("running"); return first != nil })
	suspend(t, h, first.ID)
	h.until("the run's continuation", a, func() bool { return h.continuations() == 1 })
	h.until("the continuation's end", a, func() bool {
		var state string
		err := h.db.QueryRow(`SELECT state FROM execution_requests WHERE input_continuation_ref IS NOT NULL`).Scan(&state)
		if err != nil || state != "terminal" {
			return false
		}
		attempts := h.attempts()
		return len(attempts) == 2 && attempts[0].State == "quiesced" && attempts[1].State == "quiesced"
	})
	for _, at := range h.attempts() {
		if at.State != "quiesced" || at.ExitCode == nil || at.ID == first.ID && *at.ExitCode != 75 || at.ID != first.ID && *at.ExitCode != 0 {
			exit := "none"
			if at.ExitCode != nil {
				exit = fmt.Sprint(*at.ExitCode)
			}
			t.Fatalf("attempt %s: %s, exit %s", at.ID, at.State, exit)
		}
	}
	h.waitAttemptsExited()
}

func TestAFencedAgentsExitedAttemptIsSettledByTheAgentReplacingIt(t *testing.T) {
	h := newHarness(t)
	gone := h.startAgent(harnessDir(t), true)
	h.project("__test-harness-worker")
	var first *store.AttemptView
	h.until("the run's launch", gone, func() bool { first = h.attemptIn("running"); return first != nil })
	h.gpu.freeze(time.Now().UTC())
	suspend(t, h, first.ID)
	h.until("the run's exit", gone, func() bool { return h.attemptIn("exited") != nil })
	for until := time.Now().Add(time.Second); time.Now().Before(until); time.Sleep(50 * time.Millisecond) {
		gone.tick()
		if h.attemptIn("exited") == nil || h.continuations() != 0 {
			t.Fatal("settled by its agent with no GPU observation after the exit")
		}
	}
	h.agentGone()
	if status, body := h.post("/api/nodes/n/fence", map[string]any{"confirm_agent_gone": true, "reason": "harness"}); status != http.StatusOK {
		t.Fatalf("fence: %d %s", status, body)
	}
	h.gpu.freeze(time.Time{})
	replacement := h.startAgent(harnessDir(t), true)
	h.until("the exited attempt settled by the replacing agent", replacement, func() bool {
		return h.attemptIn("exited") == nil && h.continuations() == 1
	})
	h.waitAttemptsExited()
}

func TestAnAgentStartedWithItsExecutorDisabledStopsWhatItRan(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a Windows host-process attempt left by an agent that restarted is found only through its job object's name, which may be gone (#128 U3); Windows executors run wslc")
	}
	h := newHarness(t)
	logDir := harnessDir(t)
	a := h.startAgent(logDir, true)
	beat := filepath.Join(harnessDir(t), "beat")
	h.project("__test-harness-sleep", beat)
	var first *store.AttemptView
	h.until("the run's launch", a, func() bool {
		first = h.attemptIn("running")
		_, err := os.Stat(beat)
		return first != nil && err == nil
	})
	h.startAgent(logDir, false)
	h.until("the disabled executor's attempt stopped", nil, func() bool {
		before, err := os.Stat(beat)
		if err != nil {
			return false
		}
		time.Sleep(300 * time.Millisecond)
		after, err := os.Stat(beat)
		return err == nil && before.ModTime().Equal(after.ModTime())
	})
	var state string
	if err := h.db.QueryRow(`SELECT state FROM attempts WHERE id=$1`, first.ID).Scan(&state); err != nil || state == "running" {
		t.Fatalf("the attempt of the disabled executor: %s %v", state, err)
	}
	body, err := os.ReadFile(beat)
	pid, convErr := strconv.Atoi(strings.Fields(string(body) + " x")[0])
	if err != nil || convErr != nil {
		t.Fatalf("the attempt's pid in %q: %v %v", body, err, convErr)
	}
	waitExited(t, "the attempt's process", pid)
	h.waitAttemptsExited()
}
