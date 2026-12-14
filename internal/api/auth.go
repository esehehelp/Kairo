package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"kairo/internal/buildinfo"
	"kairo/internal/store"
)

const (
	roleNone   = ""
	roleAny    = "any"
	roleRead   = store.RoleRead
	roleAdmin  = store.RoleAdmin
	roleNode   = store.RoleNode
	roleWorker = store.RoleWorker
)

type Principal struct {
	Role       string                `json:"role"`
	Name       string                `json:"name,omitempty"`
	Kind       string                `json:"kind,omitempty"`
	OnBehalfOf string                `json:"on_behalf_of,omitempty"`
	TokenID    string                `json:"-"`
	NodeID     string                `json:"node_id,omitempty"`
	Worker     *store.WorkerIdentity `json:"-"`
}

const (
	reasonHeader  = "X-Kairo-Reason"
	sessionHeader = "X-Kairo-Session"
)

var (
	ErrReasonNeeded  = errors.New("a change made with an agent token needs a reason")
	ErrAuditDown     = errors.New("the audit log cannot be written, so a change made with an agent token is refused")
	auditedReads     = map[string]bool{"/api/control/snapshot": true}
	auditTextLimit   = 1024
	auditWriteFor    = 10 * time.Second
	auditTextInvalid = errors.New("is not UTF-8 text of at most 1 KiB")
)

func (p Principal) agent() bool { return p.Kind == store.TokenAgent }

type principalKey struct{}

func principalOf(r *http.Request) Principal {
	p, _ := r.Context().Value(principalKey{}).(Principal)
	return p
}

const attemptTokenPrefix = "kairo_worker_"

func (s *Server) authenticate(r *http.Request) (Principal, error) {
	header := r.Header.Get("Authorization")
	if v, ok := serviceCredential(r); ok {
		header = v
	}
	token, ok := strings.CutPrefix(header, "Bearer ")
	if !ok || token == "" {
		return Principal{}, store.ErrUnauthorized
	}
	if strings.HasPrefix(token, attemptTokenPrefix) {
		identity, err := s.Store.AuthenticateWorkerToken(r.Context(), token)
		if err != nil {
			return Principal{}, err
		}
		return Principal{Role: roleWorker, Name: identity.AttemptID, Worker: &identity}, nil
	}
	value, err := s.Store.AuthenticateAPIToken(r.Context(), token)
	if err != nil {
		return Principal{}, err
	}
	p := Principal{Role: value.Role, Name: value.Name, Kind: value.Kind, TokenID: value.ID}
	if value.NodeID != nil {
		p.NodeID = *value.NodeID
	}
	if value.OnBehalfOf != nil {
		p.OnBehalfOf = *value.OnBehalfOf
	}
	return p, nil
}

func allows(role string, p Principal) bool {
	switch role {
	case roleAny:
		return true
	case roleRead:
		return p.Role == roleRead || p.Role == roleAdmin
	default:
		return p.Role == role
	}
}

func (s *Server) authorize(role string, next http.HandlerFunc) http.HandlerFunc {
	if role == roleNone {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		p, err := s.authenticate(r)
		if err != nil {
			writeError(w, err)
			return
		}
		if !allows(role, p) {
			writeError(w, ErrForbidden)
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, p)))
	}
}

func actorOr(r *http.Request, actor string) string {
	p := principalOf(r)
	if p.agent() {
		return p.Name + " (agent for " + p.OnBehalfOf + ")"
	}
	if strings.TrimSpace(actor) != "" {
		return actor
	}
	return p.Name
}

func auditText(header, value string) (string, error) {
	if !utf8.ValidString(value) || len(value) > auditTextLimit {
		return "", fmt.Errorf("%s %w", header, auditTextInvalid)
	}
	return value, nil
}

func (s *Server) audited(pattern string, next http.HandlerFunc) http.HandlerFunc {
	method, route, _ := strings.Cut(pattern, " ")
	if (method == http.MethodGet || method == http.MethodHead) && !auditedReads[route] {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		p := principalOf(r)
		if p.Role != roleAdmin && p.Role != roleRead {
			next(w, r)
			return
		}
		reason, rerr := auditText(reasonHeader, strings.TrimSpace(r.Header.Get(reasonHeader)))
		session, serr := auditText(sessionHeader, strings.TrimSpace(r.Header.Get(sessionHeader)))
		if err := errors.Join(rerr, serr); err != nil {
			writeError(w, err)
			return
		}
		entry := store.AuditEntry{TokenID: p.TokenID, Principal: p.Name, Kind: p.Kind, Method: method, Route: route, Path: strings.ToValidUTF8(r.URL.Path, "\uFFFD")}
		if entry.Kind == "" {
			entry.Kind = store.TokenHuman
		}
		if p.OnBehalfOf != "" {
			entry.OnBehalfOf = &p.OnBehalfOf
		}
		if session != "" {
			entry.Session = &session
		}
		if reason != "" {
			entry.Reason = &reason
		}
		logger := s.Logger
		if logger == nil {
			logger = slog.Default()
		}
		auditCtx := func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.WithoutCancel(r.Context()), auditWriteFor)
		}
		ctx, cancel := auditCtx()
		defer cancel()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		if p.agent() && reason == "" {
			writeError(sw, fmt.Errorf("%w: send it in the %s header (kairo sends KAIRO_REASON)", ErrReasonNeeded, reasonHeader))
			entry.Status = sw.status
			if err := s.Store.RecordAudit(ctx, entry); err != nil {
				logger.Warn("audit entry of a refused change not recorded", "principal", p.Name, "route", pattern, "path", entry.Path, "error", err)
			}
			return
		}
		id, err := s.Store.BeginAudit(ctx, entry)
		if err != nil {
			logger.Warn("audit entry not recorded", "principal", p.Name, "route", pattern, "path", entry.Path, "error", err)
			if p.agent() {
				writeError(w, fmt.Errorf("%w: %v", ErrAuditDown, err))
				return
			}
		}
		next(sw, r)
		if id != 0 {
			after, done := auditCtx()
			defer done()
			if err := s.Store.FinishAudit(after, id, sw.status); err != nil {
				logger.Warn("audit entry's outcome not recorded", "id", id, "principal", p.Name, "route", pattern, "status", sw.status, "error", err)
			}
		}
	}
}

func (s *Server) listAudit(w http.ResponseWriter, r *http.Request) {
	f := store.AuditFilter{Since: time.Now().Add(-24 * time.Hour), Principal: r.URL.Query().Get("principal")}
	if since := r.URL.Query().Get("since"); since != "" {
		if d, err := time.ParseDuration(since); err == nil {
			f.Since = time.Now().Add(-d)
		} else if t, err := time.Parse(time.RFC3339Nano, since); err == nil {
			f.Since = t
		} else {
			writeError(w, fmt.Errorf("since %q is neither a duration nor an RFC 3339 time", since))
			return
		}
	}
	if limit := r.URL.Query().Get("limit"); limit != "" {
		n, err := strconv.Atoi(limit)
		if err != nil {
			writeError(w, fmt.Errorf("limit %q is not a number", limit))
			return
		}
		f.Limit = n
	}
	entries, err := s.Store.ListAudit(r.Context(), f)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

func (s *Server) whoami(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	body := map[string]any{"role": p.Role, "name": p.Name, "version": buildinfo.Version()}
	if p.Kind != "" {
		body["kind"] = p.Kind
	}
	if p.OnBehalfOf != "" {
		body["on_behalf_of"] = p.OnBehalfOf
	}
	if p.NodeID != "" {
		body["node_id"] = p.NodeID
	}
	if p.Worker != nil {
		body["attempt_id"] = p.Worker.AttemptID
	}
	writeJSON(w, http.StatusOK, body)
}
