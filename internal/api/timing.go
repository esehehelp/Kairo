package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"kairo/internal/store/dbtx"
)

const defaultSlowRequest = 2 * time.Second

type receivedKey struct{}

func receivedAt(ctx context.Context) time.Time {
	if at, ok := ctx.Value(receivedKey{}).(time.Time); ok {
		return at
	}
	return time.Now()
}

func (s *Server) timed(pattern string, next http.HandlerFunc) http.HandlerFunc {
	slow := s.SlowRequest
	if slow <= 0 {
		slow = defaultSlowRequest
	}
	return func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next(sw, r.WithContext(dbtx.WithHolder(context.WithValue(r.Context(), receivedKey{}, started), pattern)))
		took := time.Since(started)
		if !sw.answered.IsZero() {
			took = sw.answered.Sub(started)
		}
		if took >= slow {
			logger := s.Logger
			if logger == nil {
				logger = slog.Default()
			}
			logger.Warn("slow request", "route", pattern, "status", sw.status, "seconds", took.Seconds(), "remote", r.RemoteAddr)
		}
	}
}

type statusWriter struct {
	http.ResponseWriter
	status   int
	wrote    bool
	answered time.Time
}

func (w *statusWriter) WriteHeader(status int) {
	if !w.wrote {
		w.status, w.wrote, w.answered = status, true, time.Now()
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if !w.wrote {
		w.wrote, w.answered = true, time.Now()
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
