package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
	"kairo/internal/store/data"
)

type declareCall struct {
	nodeID    string
	d         *machine.Declaration
	hash      string
	readError string
	dryRun    bool
	withdraw  bool
}

type fakeDeclarer struct {
	calls  []declareCall
	result store.DeclareResult
	err    error
}

func (f *fakeDeclarer) Declare(_ context.Context, nodeID string, d *machine.Declaration, hash, readError string, dryRun bool) (store.DeclareResult, error) {
	f.calls = append(f.calls, declareCall{nodeID: nodeID, d: d, hash: hash, readError: readError, dryRun: dryRun})
	return f.result, f.err
}

func (f *fakeDeclarer) Withdraw(_ context.Context, nodeID string) (store.DeclareResult, error) {
	f.calls = append(f.calls, declareCall{nodeID: nodeID, withdraw: true})
	return f.result, f.err
}

func TestTheAgentSendsItsHostDeclarationOnceItHasSettled(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), machine.DeclarationFile)
	fake := &fakeDeclarer{result: store.DeclareResult{Applied: true}}
	h := &hostDeclaration{client: fake, nodeID: "n", path: path, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	at := time.Now()
	poll := func(after time.Duration) int {
		t.Helper()
		at = at.Add(after)
		h.once(ctx, at)
		return len(fake.calls)
	}
	write("gpus = [\"GPU-1\"]\n")
	if n := poll(0); n != 0 {
		t.Fatalf("sent a file just read, which may be half written: %+v", fake.calls)
	}
	if n := poll(100 * time.Millisecond); n != 0 {
		t.Fatalf("sent a file read twice within a moment: %+v", fake.calls)
	}
	if n := poll(declarationReadEvery); n != 1 || fake.calls[0].d == nil || fake.calls[0].d.GPUs[0] != "GPU-1" || fake.calls[0].dryRun || fake.calls[0].nodeID != "n" {
		t.Fatalf("a settled file: %+v", fake.calls)
	}
	first := fake.calls[0].hash
	if n := poll(time.Minute); n != 1 {
		t.Fatalf("sent an unchanged file again within minutes: %d", n)
	}
	if n := poll(declarationSendEvery); n != 2 || fake.calls[1].hash != first {
		t.Fatalf("not sent again after a while: %+v", fake.calls)
	}
	write("gpus = [\"GPU-1\"]\n[host]\n")
	poll(declarationReadEvery)
	write("gpus = [\"GPU-2\"]\n")
	if n := poll(declarationReadEvery); n != 2 {
		t.Fatalf("sent a file that changed between two reads: %+v", fake.calls[2:])
	}
	fake.err = errors.New("response lost")
	if n := poll(declarationReadEvery); n != 3 || fake.calls[2].d.GPUs[0] != "GPU-2" {
		t.Fatalf("GPU-2 not sent: %+v", fake.calls[2:])
	}
	fake.err = nil
	write("gpus = [\"GPU-1\"]\n")
	poll(declarationReadEvery)
	if n := poll(declarationReadEvery); n != 4 || fake.calls[3].hash != first {
		t.Fatalf("the file put back after a lost response is not sent: %+v", fake.calls[3:])
	}
	write("gpus = [\n")
	poll(declarationReadEvery)
	if n := poll(declarationReadEvery); n != 5 || fake.calls[4].d != nil || fake.calls[4].readError == "" {
		t.Fatalf("a broken file: %+v", fake.calls[4:])
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	poll(declarationReadEvery)
	if n := poll(declarationReadEvery); n != 6 || !fake.calls[5].withdraw {
		t.Fatalf("a removed file is not withdrawn: %+v", fake.calls[5:])
	}
	if n := poll(declarationReadEvery); n != 6 {
		t.Fatalf("withdrawn again at once: %d", n)
	}
}

func TestExportWritesANodesPartAsItsHostTOML(t *testing.T) {
	part := machine.Declaration{GPUs: []string{"GPU-1"}, Host: &machine.Host{ID: "box", Nodes: []string{"n"}, Controller: "box-controller", MaxSlowdown: 0.05},
		Stores: []machine.Store{{ID: "s", Class: machine.StoreVolatile, Node: "n", Root: "D:/v", Filesystem: "D:"}}}
	server := fakeAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/machines/nodes/n/declaration":
			writeJSONResponse(w, http.StatusOK, part)
		default:
			writeJSONResponse(w, http.StatusNotFound, map[string]string{"error": "not found: node " + r.URL.Path, "code": "not_found"})
		}
	}))
	defer server.Close()
	out, err := captureStdout(t, func() error { return run([]string{"machine", "export", "--api", server.URL, "n"}) })
	if err != nil {
		t.Fatal(err)
	}
	got, err := machine.ParseDeclaration(out, "n")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if !machine.SamePart(got, part) {
		t.Fatalf("exported:\n%s", out)
	}
	if out, err = captureStdout(t, func() error { return run([]string{"machine", "export", "--api", server.URL, "typo"}) }); err == nil || out != "" {
		t.Fatalf("an unknown node exported: %q %v", out, err)
	}
}

func TestMachineShowNamesWhyAHostsDeclarationWaits(t *testing.T) {
	out := formatDeclarations([]store.NodeDeclaration{
		{NodeID: "a", Declaration: &machine.Declaration{}, DeclarationHash: "h", AppliedHash: "h", AppliedAt: "t1", ReceivedAt: "t0"},
		{NodeID: "b", Declaration: &machine.Declaration{}, DeclarationHash: "h2", AppliedHash: "h1", Problem: "GPU-0 is leased", ReadError: "line 2", ReceivedAt: "t0"},
		{NodeID: "c", Declaration: &machine.Declaration{}, DeclarationHash: "h3", Problem: "GPU-0 is leased", ReceivedAt: "t0"},
	})
	for _, want := range []string{"a     applied ", "b     pending, file not read ", "c     never applied ", "b: not applied yet (tried again every minute): GPU-0 is leased",
		"b: its host.toml is not read (the last one read stays): line 2"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}

func TestMachineCheckFailsWhenTheDeclarationWouldNotBeApplied(t *testing.T) {
	if got := formatCheck("host.toml", "n", store.DeclareResult{Problem: "GPU-0 is leased"}); !strings.Contains(got, "would not be applied yet: GPU-0 is leased") {
		t.Fatalf("check of a refused declaration: %s", got)
	}
}

func TestTheFirstApplicationOfAHostFileIsLoggedAfterItWasMissing(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), machine.DeclarationFile)
	var logged strings.Builder
	fake := &fakeDeclarer{}
	h := &hostDeclaration{client: fake, nodeID: "n", path: path, logger: slog.New(slog.NewTextHandler(&logged, nil))}
	at := time.Now()
	h.once(ctx, at)
	h.once(ctx, at.Add(declarationReadEvery))
	if len(fake.calls) != 1 || !fake.calls[0].withdraw || logged.Len() != 0 {
		t.Fatalf("a missing file: %+v %q", fake.calls, logged.String())
	}
	if err := os.WriteFile(path, []byte("gpus = []\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	fake.result = store.DeclareResult{Applied: true}
	h.once(ctx, at.Add(2*declarationReadEvery))
	h.once(ctx, at.Add(3*declarationReadEvery))
	if len(fake.calls) != 2 || !strings.Contains(logged.String(), "host declaration applied") {
		t.Fatalf("the file's first application is not logged: %+v %q", fake.calls, logged.String())
	}
}

func TestMachineCheckTriesTheBootstrapAddressWhenTheServerIsNotReached(t *testing.T) {
	var asked map[string]any
	server := fakeAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/agent/declare" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&asked)
		writeJSONResponse(w, http.StatusOK, store.DeclareResult{Applied: true, MachineApplyResult: store.MachineApplyResult{DryRun: true}})
	}))
	defer server.Close()
	kind := map[string]string{"windows": "wslc"}[runtime.GOOS]
	if kind == "" {
		kind = "incus"
	}
	dir := t.TempDir()
	agent := fmt.Sprintf("server_url = \"http://127.0.0.2:1\"\ninsecure_http = true\ntoken = %q\n[node]\nid = \"n\"\nname = \"n\"\n[[executors]]\nid = \"n-x\"\nkind = %q\n[fabric]\nenabled = true\nbootstrap_url = %q\n", testToken, kind, server.URL)
	if err := os.WriteFile(filepath.Join(dir, "agent.toml"), []byte(agent), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, machine.DeclarationFile), []byte("gpus = []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := captureStdout(t, func() error {
		return run([]string{"machine", "check", "--agent-config", filepath.Join(dir, "agent.toml")})
	})
	if err != nil || !strings.Contains(out, "would apply: no changes") {
		t.Fatalf("check through the bootstrap address: %q %v", out, err)
	}
	if asked["node_id"] != "n" || asked["dry_run"] != true {
		t.Fatalf("asked: %+v", asked)
	}
}

func TestMachineForgetSaysWhatGoesAndWhatComesNext(t *testing.T) {
	r := store.MachineForgetResult{Node: "pve1", GPUs: []string{"GPU-1"}, Stores: []string{"pve1-v"}, DataLeft: []string{"pve1-v"}, Central: true}
	r.Changes = []store.MachineChange{{UUID: "GPU-1", From: "pve1"}}
	r.StoreChanges = []data.StoreChange{{Store: "pve1-v", From: &machine.Store{ID: "pve1-v"}}}
	dry := formatMachineForget(r)
	for _, want := range []string{"GPU GPU-1: node pve1 -> -", "store pve1-v: no longer declared", "kairo data forget --store pve1-v", "nothing changed: run again with --confirm"} {
		if !strings.Contains(dry, want) {
			t.Fatalf("dry run, %q missing:\n%s", want, dry)
		}
	}
	r.Forgotten = true
	if done := formatMachineForget(r); !strings.Contains(done, "1 GPU(s) and 1 store(s) forgotten; it no longer declares itself") || strings.Contains(done, "--confirm") {
		t.Fatalf("forgotten:\n%s", done)
	}
}
