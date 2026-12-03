package loader

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type capture struct{ auth map[string]string }

func (c *capture) RoundTrip(r *http.Request) (*http.Response, error) {
	c.auth[r.URL.String()] = r.Header.Get("Authorization")
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("data")), ContentLength: 4, Request: r}, nil
}

func TestAHuggingFaceFileIsAskedForWithTheNodesToken(t *testing.T) {
	token := filepath.Join(t.TempDir(), "hf-token")
	if err := os.WriteFile(token, []byte("hf_secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &capture{auth: map[string]string{}}
	origin := HTTPOrigin{Client: &http.Client{Transport: c}, TokenFile: token}
	want := map[string]string{
		"https://huggingface.co/datasets/org/private/resolve/0123456789012345678901234567890123456789/a.parquet": "Bearer hf_secret",
		"https://cdn-lfs.huggingface.co/repos/x": "Bearer hf_secret",
		"https://example.com/huggingface.co/a":   "",
		"https://huggingface.co.example.com/a":   "",
		"http://huggingface.co/a":                "",
	}
	for u := range want {
		body, err := origin.ReadFrom(context.Background(), File{Name: "a", URL: u}, 0)
		if err != nil {
			t.Fatal(err)
		}
		body.Close()
	}
	for u, auth := range want {
		if c.auth[u] != auth {
			t.Fatalf("%s asked with %q, want %q", u, c.auth[u], auth)
		}
	}
}
