package api

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSlowRequestsAreLogged(t *testing.T) {
	var logs bytes.Buffer
	s := &Server{SlowRequest: 50 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(&logs, nil))}
	slow := s.timed("GET /api/attempts/{attempt}/commands", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(80 * time.Millisecond)
		w.WriteHeader(http.StatusTeapot)
	})
	fast := s.timed("GET /health", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) })
	fast(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/health", nil))
	if logs.Len() != 0 {
		t.Fatalf("a fast request was logged: %s", logs.String())
	}
	rec := httptest.NewRecorder()
	slow(rec, httptest.NewRequest(http.MethodGet, "/api/attempts/att_secretish/commands", nil))
	line := logs.String()
	if rec.Code != http.StatusTeapot || !strings.Contains(line, "slow request") || !strings.Contains(line, `route="GET /api/attempts/{attempt}/commands"`) ||
		!strings.Contains(line, "status=418") || strings.Contains(line, "att_secretish") {
		t.Fatalf("logged %q (status %d)", line, rec.Code)
	}
}

func TestAStreamThatStartsAnsweringAtOnceIsNotTakenForSlow(t *testing.T) {
	var logs bytes.Buffer
	s := &Server{SlowRequest: 50 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(&logs, nil))}
	stream := s.timed("GET /api/worker/control-snapshot", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("the first part"))
		time.Sleep(80 * time.Millisecond)
		_, _ = w.Write([]byte("the rest"))
	})
	stream(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/worker/control-snapshot", nil))
	if logs.Len() != 0 {
		t.Fatalf("a stream that started answering at once was logged slow: %s", logs.String())
	}
}
