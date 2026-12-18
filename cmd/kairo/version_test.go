package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"kairo/internal/store"
)

func TestVersionSaysTheBuildOfEachLiveNodesAgent(t *testing.T) {
	daemon := "aaaaaaaaaaaa"
	nodes := []store.NodeBuild{{NodeID: "p14s", Build: "bbbbbbbbbbbb"}, {NodeID: "pve0", Build: "aaaaaaaaaaaa"}, {NodeID: "roboken0"}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			writeJSONResponse(w, http.StatusOK, map[string]any{"ok": true, "api": 1, "version": daemon})
		case "/api/whoami":
			writeJSONResponse(w, http.StatusOK, map[string]any{"name": "operator", "role": "admin", "version": "aaaaaaaaaaaa"})
		case "/api/hardware":
			writeJSONResponse(w, http.StatusOK, map[string]any{"hosts": []any{}})
		case "/api/resources":
			writeJSONResponse(w, http.StatusOK, map[string]any{"resources": []any{}, "external_claims": []any{}, "undeclared_gpus": []any{}, "nodes": nodes})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	out, err := captureStdout(t, func() error { return run([]string{"version", "--api", server.URL}) })
	want := "daemon aaaaaaaaaaaa\n" +
		"agent p14s bbbbbbbbbbbb, not the daemon's build\n" +
		"agent pve0 aaaaaaaaaaaa\n" +
		"agent roboken0 unknown (it predates build reporting), not the daemon's build\n"
	if err != nil || !strings.HasSuffix(out, want) {
		t.Fatalf("version: %v\n%s\nwant it to end with\n%s", err, out, want)
	}
	out, err = captureStdout(t, func() error { return run([]string{"doctor", "--api", server.URL}) })
	if err != nil || !strings.Contains(out, want+"\n") {
		t.Fatalf("doctor: %v\n%s\nwant it to hold\n%s", err, out, want)
	}
	daemon = "unknown"
	out, err = captureStdout(t, func() error { return run([]string{"version", "--api", server.URL}) })
	if err != nil || strings.Contains(out, "not the daemon's build") || !strings.Contains(out, "\nagent p14s bbbbbbbbbbbb\n") {
		t.Fatalf("version against a daemon that does not know its build: %v %q", err, out)
	}
	nodes = nil
	out, err = captureStdout(t, func() error { return run([]string{"version", "--api", server.URL}) })
	if err != nil || strings.Contains(out, "agent ") {
		t.Fatalf("version with no live node: %v %q", err, out)
	}
}
