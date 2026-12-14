package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"kairo/internal/api"
)

func TestASourceUploadCarriesTheAgentsReasonAndSession(t *testing.T) {
	t.Setenv("KAIRO_REASON", "apply the 2-min diagnostic")
	t.Setenv("KAIRO_SESSION", "win-neo-ime")
	var got http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Clone()
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()
	pack := filepath.Join(t.TempDir(), "pack.tar.zst")
	if err := os.WriteFile(pack, []byte("pack"), 0o600); err != nil {
		t.Fatal(err)
	}
	client := &apiClient{baseURL: server.URL, token: "kairo_admin_x", http: server.Client()}
	if _, err := uploadSource(client, api.SourceUpload{ID: "src_00000000000000000000000000000000", Project: "neo-ime"}, pack); err != nil {
		t.Fatal(err)
	}
	if got.Get("Authorization") != "Bearer kairo_admin_x" || got.Get("X-Kairo-Reason") != "apply the 2-min diagnostic" || got.Get("X-Kairo-Session") != "win-neo-ime" {
		t.Fatalf("the source upload's headers: Authorization %q, reason %q, session %q", got.Get("Authorization"), got.Get("X-Kairo-Reason"), got.Get("X-Kairo-Session"))
	}
}
