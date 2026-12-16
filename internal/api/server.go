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

const APIVersion = 1

type Server struct {
	Store               *store.Store
	ObserveOnly         bool
	CentralRoom         bool
	FabricPrefix        string
	FabricASN           uint32
	FabricVXLANPort     int
	FabricSegmentPrefix string
	FabricServicePolicy string
	FabricStun          []string
	FabricNetworks      []store.FabricNetwork
	FabricDaemonNode    string
	FabricReflectors    []string
	LogDirectory        string
	SourceDirectory     string
	TempDirectory       string
	DumpDatabase        func(ctx context.Context, w io.Writer) error
	ControlFiles        []string
	SlowRequest         time.Duration
	Logger              *slog.Logger
	ServiceCA           []byte
	ServiceTransport    http.RoundTripper

	serviceOnce  sync.Once
	serviceRT    http.RoundTripper
	serviceErr   error
	serviceLoads serviceLoads
	clocks       agentClocks

	logMu    sync.Mutex
	sourceMu sync.Mutex
	pruneMu  sync.RWMutex
	logDirMu sync.Mutex
	logDir   string
}

var (
	errObserveOnly = errors.New("operation is disabled in observe-only mode")
	ErrForbidden   = errors.New("token is not allowed to do this")
)

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	for _, rt := range s.routes() {
		pattern := rt.method + " " + rt.pattern
		handler := s.authorize(rt.role, s.scoped(pattern, rt.role, rt.handler))
		if !strings.HasPrefix(rt.pattern, servicesRoute) {
			handler = s.timed(pattern, s.authorize(rt.role, s.audited(pattern, s.scoped(pattern, rt.role, rt.handler))))
		}
		mux.HandleFunc(pattern, handler)
	}
	return mux
}

var errorCodes = []struct {
	code   string
	status int
	err    error
}{
	{"unauthorized", http.StatusUnauthorized, store.ErrUnauthorized},
	{"forbidden", http.StatusForbidden, ErrForbidden},
	{"not_found", http.StatusNotFound, store.ErrNotFound},
	{"secret", http.StatusBadRequest, store.ErrSecret},
	{"stale_epoch", http.StatusConflict, store.ErrStaleEpoch},
	{"execution_started", http.StatusConflict, store.ErrExecutionStarted},
	{"launch_revoked", http.StatusConflict, store.ErrLaunchRevoked},
	{"idempotency_conflict", http.StatusConflict, store.ErrIdempotencyConflict},
	{"orchestration_conflict", http.StatusConflict, store.ErrOrchestrationConflict},
	{"task_name_taken", http.StatusConflict, store.ErrTaskNameTaken},
	{"project_removal_refused", http.StatusConflict, store.ErrProjectRemovalRefused},
	{"project_removing", http.StatusConflict, store.ErrProjectRemoving},
	{"spec_file_refused", http.StatusConflict, store.ErrSpecFileRefused},
	{"not_abandonable", http.StatusConflict, store.ErrNotAbandonable},
	{"pack_abandoned", http.StatusConflict, store.ErrPackAbandoned},
	{"worker_rank_taken", http.StatusConflict, store.ErrWorkerRankTaken},
	{"task_conflict", http.StatusConflict, store.ErrTaskConflict},
	{"ownership_conflict", http.StatusConflict, store.ErrOwnershipConflict},
	{"machine_conflict", http.StatusConflict, store.ErrMachineConflict},
	{"machine_forget_refused", http.StatusConflict, store.ErrMachineForgetRefused},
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
	{"forget_refused", http.StatusConflict, store.ErrForgetRefused},
	{"removal_refused", http.StatusConflict, store.ErrRemovalRefused},
	{"gate_closed", http.StatusLocked, store.ErrGateClosed},
	{"observe_only", http.StatusLocked, errObserveOnly},
	{"reason_needed", http.StatusPreconditionRequired, ErrReasonNeeded},
	{"agent_unnamed", http.StatusPreconditionRequired, ErrAgentUnnamed},
	{"audit_down", http.StatusServiceUnavailable, ErrAuditDown},
	{"audit_text", http.StatusBadRequest, auditTextInvalid},
}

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

const codeInternal = "internal"

func writeError(w http.ResponseWriter, err error) {
	status, code := errorStatus(err)
	writeJSON(w, status, map[string]string{"error": err.Error(), "code": code})
}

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
		return http.StatusServiceUnavailable, codeInternal
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return http.StatusServiceUnavailable, codeInternal
	case errors.Is(err, sql.ErrConnDone), errors.Is(err, sql.ErrTxDone):
		return http.StatusInternalServerError, codeInternal
	}
	return http.StatusBadRequest, "bad_request"
}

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
