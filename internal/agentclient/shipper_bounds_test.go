package agentclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"kairo/internal/api"
)

type fakeLogDaemon struct {
	mu    sync.Mutex
	sizes map[string]int64
	calls int
	stall bool
}

func (f *fakeLogDaemon) serve(t *testing.T) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in api.AgentLogAppend
		_ = json.NewDecoder(r.Body).Decode(&in)
		f.mu.Lock()
		f.calls++
		stall := f.stall
		if !stall && in.Offset == f.sizes[in.Name] {
			f.sizes[in.Name] += int64(len(in.Data))
		}
		size := f.sizes[in.Name]
		f.mu.Unlock()
		if stall {
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]int64{"size": size})
	}))
	t.Cleanup(ts.Close)
	return ts
}

func TestOldShippedLogsAreRemovedAndUnshippedOnesKept(t *testing.T) {
	f := &fakeLogDaemon{sizes: map[string]int64{}}
	ts := f.serve(t)
	dir := t.TempDir()
	write := func(name, body string, age time.Duration) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		at := time.Now().Add(-age)
		if err := os.Chtimes(p, at, at); err != nil {
			t.Fatal(err)
		}
		return p
	}
	old := write("att_old.stdout.log", "done\n", 30*24*time.Hour)
	recent := write("att_new.stdout.log", "running\n", time.Minute)
	other := write("notes.log", "x", 30*24*time.Hour)
	quiet := write("att_quiet.stderr.log", "still running", 30*24*time.Hour)
	if err := os.MkdirAll(filepath.Join(dir, "running"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "running", "att_quiet.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := &LogShipper{Client: New(ts.URL, "token", nil), Dir: dir}
	s.Sweep(context.Background())
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("an old log shipped whole kept: %v", err)
	}
	for _, p := range []string{recent, other, quiet} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("%s removed: %v", p, err)
		}
	}
	if f.sizes["att_old.stdout.log"] != 5 || f.sizes["att_new.stdout.log"] != 8 {
		t.Fatalf("shipped %v", f.sizes)
	}
}

func TestASweepStopsAtADaemonThatDoesNotAnswer(t *testing.T) {
	f := &fakeLogDaemon{sizes: map[string]int64{}, stall: true}
	ts := f.serve(t)
	dir := t.TempDir()
	for _, name := range []string{"att_a.stdout.log", "att_b.stdout.log", "att_c.stdout.log"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s := &LogShipper{Client: New(ts.URL, "token", nil), Dir: dir}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	at := time.Now()
	s.Sweep(ctx)
	if f.calls != 1 || time.Since(at) > 3*time.Second {
		t.Fatalf("%d calls in %s: the rest of the sweep was not given up", f.calls, time.Since(at))
	}
}
