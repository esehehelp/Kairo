package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store"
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
