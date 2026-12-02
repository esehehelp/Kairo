package api

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"kairo/internal/buildinfo"
	"kairo/internal/store"

	"github.com/jackc/pgx/v5/pgconn"
)

// APIVersion is the version of the API contract, reported by GET /health. It
// changes only when a change would break an existing client.
const APIVersion = 1

// Server is the daemon's HTTP API: one /api surface for operators, node
// agents and the processes of attempts, each authenticated by a bearer token
// (see auth.go and routes.go).
type Server struct {
	Store       *store.Store
	ObserveOnly bool
	// FabricPrefix is the fabric's network (the daemon's [fabric] prefix;
	// "": no fabric), FabricASN and FabricVXLANPort how its routing runs
	// (0: the defaults), FabricSegmentPrefix where segments' subnets are
	// taken from ("": no segments).
	FabricPrefix        string
	FabricASN           uint32
	FabricVXLANPort     int
	FabricSegmentPrefix string
	// LogDirectory receives attempt logs shipped by node agents.
	LogDirectory string
	// SourceDirectory keeps code snapshots (sources.go; "": none kept).
	SourceDirectory string
	// DumpDatabase writes the database's dump (pg_dump -Fc) for the control
	// snapshot (control.go; nil: none); ControlFiles go into it too (the
	// daemon's configuration and TLS).
	DumpDatabase func(ctx context.Context, w io.Writer) error
	ControlFiles []string
	// SlowRequest: a request that takes this long or longer is logged at
	// WARN (timed; 0 is 2 s). Logger receives it (nil: slog's default).
	SlowRequest      time.Duration
	Logger           *slog.Logger
	ServiceCA        []byte
	ServiceTransport http.RoundTripper

	serviceOnce sync.Once
	serviceRT   http.RoundTripper
	serviceErr  error

	logMu sync.Mutex
	// sourceMu: one snapshot sent is kept at a time (sources.go).
	sourceMu sync.Mutex
	// logDirMu guards logDir, the log directory resolved once it exists.
	logDirMu sync.Mutex
	logDir   string
}

var (
	errObserveOnly = errors.New("operation is disabled in observe-only mode")
	// ErrForbidden: the token is valid but its role or node does not allow this.
	ErrForbidden = errors.New("token is not allowed to do this")
)

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	for _, rt := range s.routes() {
		pattern := rt.method + " " + rt.pattern
		handler := s.authorize(rt.role, rt.handler)
		if !strings.HasPrefix(rt.pattern, servicesRoute) {
			handler = s.timed(pattern, handler)
		}
		mux.HandleFunc(pattern, handler)
	}
	return mux
}

// Errors travel as {"error": message, "code": code}; a code maps back to the
// store sentinel on the client side (ErrorForCode), so the node agent sees the
// same error values the store returns in-process.
var errorCodes = []struct {
	code   string
	status int
	err    error
}{
	{"unauthorized", http.StatusUnauthorized, store.ErrUnauthorized},
	{"forbidden", http.StatusForbidden, ErrForbidden},
	{"not_found", http.StatusNotFound, store.ErrNotFound},
	{"stale_epoch", http.StatusConflict, store.ErrStaleEpoch},
	{"execution_started", http.StatusConflict, store.ErrExecutionStarted},
	{"idempotency_conflict", http.StatusConflict, store.ErrIdempotencyConflict},
	{"orchestration_conflict", http.StatusConflict, store.ErrOrchestrationConflict},
	{"spec_file_refused", http.StatusConflict, store.ErrSpecFileRefused},
	{"not_abandonable", http.StatusConflict, store.ErrNotAbandonable},
	{"task_conflict", http.StatusConflict, store.ErrTaskConflict},
	{"ownership_conflict", http.StatusConflict, store.ErrOwnershipConflict},
	{"machine_conflict", http.StatusConflict, store.ErrMachineConflict},
	{"device_setting_conflict", http.StatusConflict, store.ErrDeviceSettingConflict},
	{"bench_conflict", http.StatusConflict, store.ErrBenchConflict},
	{"gang_not_ready", http.StatusConflict, store.ErrGangNotReady},
	{"gang_aborted", http.StatusConflict, store.ErrGangAborted},
	{"executor_live", http.StatusConflict, store.ErrExecutorLive},
	{"raw_changed", http.StatusConflict, store.ErrRawChanged},
	{"raw_evicting", http.StatusConflict, store.ErrRawEvicting},
	{"stream_refused", http.StatusForbidden, store.ErrStreamReportRefused},
	{"stream_positions", http.StatusConflict, store.ErrStreamPositions},
	{"fabric", http.StatusConflict, store.ErrFabric},
	{"release_refused", http.StatusConflict, store.ErrReleaseRefused},
	{"gate_closed", http.StatusLocked, store.ErrGateClosed},
	{"observe_only", http.StatusLocked, errObserveOnly},
}

// ErrorForCode maps a wire code back to the store sentinel (nil if none).
func ErrorForCode(code string) error {
	for _, c := range errorCodes {
		if c.code == code {
			return c.err
		}
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

// codeInternal marks a failure of the daemon rather than of the request:
// 503 when it is likely to pass (a busy database, a deadline), else 500.
// Clients treat both as transient.
const codeInternal = "internal"

func writeError(w http.ResponseWriter, err error) {
	status, code := errorStatus(err)
	writeJSON(w, status, map[string]string{"error": err.Error(), "code": code})
}

// errorStatus maps an error to its HTTP status and wire code: a store
// sentinel to its code, a database or context failure to "internal", and
// anything else (validation) to 400 bad_request.
func errorStatus(err error) (int, string) {
	for _, c := range errorCodes {
		if errors.Is(err, c.err) {
			return c.status, c.code
		}
	}
	var pgErr *pgconn.PgError
	var connectErr *pgconn.ConnectError
	var netErr net.Error
	switch {
	case errors.As(err, &pgErr):
		if transientDatabaseError(pgErr.Code) {
			return http.StatusServiceUnavailable, codeInternal
		}
		return http.StatusInternalServerError, codeInternal
	case errors.As(err, &connectErr), errors.As(err, &netErr), errors.Is(err, driver.ErrBadConn), pgconn.Timeout(err):
		// The database cannot be reached (now): the request may be retried.
		return http.StatusServiceUnavailable, codeInternal
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return http.StatusServiceUnavailable, codeInternal
	case errors.Is(err, sql.ErrConnDone), errors.Is(err, sql.ErrTxDone):
		return http.StatusInternalServerError, codeInternal
	}
	return http.StatusBadRequest, "bad_request"
}

// transientDatabaseError reports whether a PostgreSQL error code says the
// request may succeed when retried: the connection failed, the server is
// short of resources or shutting down, or a lock or serialization conflict
// gave up.
func transientDatabaseError(code string) bool {
	switch {
	case strings.HasPrefix(code, "08"), strings.HasPrefix(code, "53"), strings.HasPrefix(code, "57P"):
		return true
	case code == "40001", code == "40P01", code == "55P03":
		return true
	}
	return false
}

func decode(r *http.Request, target any) error {
	return decodeUpTo(r, target, 1<<20)
}

// decodeUpTo is decode of a request of up to limit bytes.
func decodeUpTo(r *http.Request, target any, limit int64) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, limit))
	dec.DisallowUnknownFields()
	return dec.Decode(target)
}

func decodeOptional(r *http.Request, target any) error {
	if r.Body == nil || r.ContentLength == 0 {
		return nil
	}
	return decode(r, target)
}

func queryInt(r *http.Request, key string, fallback int) int {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		return fallback
	}
	return value
}

func queryInt64(r *http.Request, key string, fallback int64) int64 {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value < 0 {
		return fallback
	}
	return value
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "api": APIVersion, "version": buildinfo.Version()})
}
