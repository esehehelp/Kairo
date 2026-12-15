package agentclient

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestReconnectSendsNewRequestsOverAFreshConnection(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.RemoteAddr] = true
		mu.Unlock()
		io.WriteString(w, "ok")
	}))
	defer srv.Close()
	c := New(srv.URL, "", nil)
	get := func() {
		t.Helper()
		resp, err := c.HTTP.Get(srv.URL + "/x")
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	get()
	get()
	mu.Lock()
	before := len(seen)
	mu.Unlock()
	if before != 1 {
		t.Fatalf("keep-alive did not reuse the connection: %d", before)
	}
	c.Reconnect()
	get()
	mu.Lock()
	after := len(seen)
	mu.Unlock()
	if after != 2 {
		t.Fatalf("a request after Reconnect reused the old connection: %d connections", after)
	}
	dialled := false
	c.DialWith(func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialled = true
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	})
	c.Reconnect()
	get()
	if !dialled {
		t.Fatal("the dial set before Reconnect was not kept")
	}
}
