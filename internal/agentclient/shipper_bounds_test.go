package agentclient

import (
	"context"
	"encoding/json"
	"fmt"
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
	mu        sync.Mutex
	sizes     map[string]int64
	calls     int
	stall     bool
	slow      time.Duration
	failAfter int64
	arrived   chan struct{}
}

func (f *fakeLogDaemon) size(name string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sizes[name]
}

func (f *fakeLogDaemon) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeLogDaemon) serve(t *testing.T) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in api.AgentLogAppend
		_ = json.NewDecoder(r.Body).Decode(&in)
		time.Sleep(f.slow)
		f.mu.Lock()
		f.calls++
		if f.arrived != nil && f.calls == 1 {
			close(f.arrived)
		}
		stall := f.stall
		refuse := f.failAfter > 0 && len(in.Data) > 0 && f.sizes[in.Name] >= f.failAfter
		if !stall && !refuse && in.Offset == f.sizes[in.Name] {
			f.sizes[in.Name] += int64(len(in.Data))
		}
		size := f.sizes[in.Name]
		f.mu.Unlock()
		if refuse {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"daemon log directory: no space left on device","code":"internal"}`))
			return
		}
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
	if f.size("att_old.stdout.log") != 5 || f.size("att_new.stdout.log") != 8 {
		t.Fatalf("shipped %d %d", f.size("att_old.stdout.log"), f.size("att_new.stdout.log"))
	}
}

func TestASweepStopsAtADaemonThatDoesNotAnswer(t *testing.T) {
	f := &fakeLogDaemon{sizes: map[string]int64{}, stall: true, arrived: make(chan struct{})}
	ts := f.serve(t)
	dir := t.TempDir()
	for _, name := range []string{"att_a.stdout.log", "att_b.stdout.log", "att_c.stdout.log"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s := &LogShipper{Client: New(ts.URL, "token", nil), Dir: dir}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		s.Sweep(ctx)
		close(done)
	}()
	select {
	case <-f.arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("the sweep's first call never reached the daemon")
	}
	cancel()
	at := time.Now()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("the sweep went on for %s after its context ended", time.Since(at))
	}
	if f.count() != 1 {
		t.Fatalf("%d calls: the rest of the sweep was not given up", f.count())
	}
}

func TestTheLastSweepEndsInTimeAtASlowDaemon(t *testing.T) {
	f := &fakeLogDaemon{sizes: map[string]int64{}, slow: 200 * time.Millisecond}
	ts := f.serve(t)
	dir := t.TempDir()
	for i := range 30 {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("att_%02d.stdout.log", i)), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s := &LogShipper{Client: New(ts.URL, "token", nil), Dir: dir, LastTimeout: time.Second}
	at := time.Now()
	s.SweepLast()
	if took := time.Since(at); took > 3*time.Second || f.count() == 0 {
		t.Fatalf("the last sweep took %s, %d calls", took, f.count())
	}
}

func TestAnOldLogIsRemovedOnlyOnceTheDaemonSaysItHasAllOfIt(t *testing.T) {
	f := &fakeLogDaemon{sizes: map[string]int64{}, failAfter: 2}
	ts := f.serve(t)
	dir := t.TempDir()
	p := filepath.Join(dir, "att_old.stdout.log")
	if err := os.WriteFile(p, []byte("hello!"), 0o644); err != nil {
		t.Fatal(err)
	}
	at := time.Now().Add(-30 * 24 * time.Hour)
	if err := os.Chtimes(p, at, at); err != nil {
		t.Fatal(err)
	}
	s := &LogShipper{Client: New(ts.URL, "token", nil), Dir: dir, Chunk: 2}
	s.Sweep(context.Background())
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("an old log the daemon took part of removed: %v", err)
	}
	if f.size("att_old.stdout.log") != 2 {
		t.Fatalf("the daemon took %d bytes", f.size("att_old.stdout.log"))
	}
	s = &LogShipper{Client: New(ts.URL, "token", nil), Dir: dir, Chunk: 2}
	s.Sweep(context.Background())
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("removed after a restart while the daemon still had part of it: %v", err)
	}
	f.mu.Lock()
	f.failAfter = 0
	f.mu.Unlock()
	s.Sweep(context.Background())
	if _, err := os.Stat(p); !os.IsNotExist(err) || f.size("att_old.stdout.log") != 6 {
		t.Fatalf("not removed once the daemon had all %d bytes: %v", f.size("att_old.stdout.log"), err)
	}
}
