package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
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
	Scopes     *[]string             `json:"scopes,omitempty"`
	Worker     *store.WorkerIdentity `json:"-"`
	Caller     json.RawMessage       `json:"-"`
	ByAgent    string                `json:"-"`
}

func callerAgent(caller json.RawMessage) string {
	if len(caller) == 0 {
		return ""
	}
	var info struct {
		RootKind string `json:"root_kind"`
		Root     *struct {
			Name  string `json:"name"`
			Agent string `json:"agent"`
		} `json:"root"`
	}
	if json.Unmarshal(caller, &info) != nil || info.RootKind != "agent" || info.Root == nil {
		return ""
	}
	name := info.Root.Agent
	if name == "" {
		name = strings.ToLower(strings.TrimSpace(info.Root.Name))
		if i := strings.Index(name, ".exe"); i > 0 {
			name = name[:i]
		}
	}
	if name == "" {
		name = "agent"
	}
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, name)
}

func (p Principal) needsReason() bool { return p.agent() || p.ByAgent != "" }

func inFamily(project, root string) bool {
	return project == root || strings.HasPrefix(project, root+"-")
}

func (p Principal) may(capability, project string) bool {
	if p.Scopes == nil {
		return p.Role == roleAdmin
	}
	for _, scope := range *p.Scopes {
		if scope == store.ScopeCluster && capability == store.ScopeCluster {
			return true
		}
		kind, target, _ := strings.Cut(scope, ":")
		if kind == capability && (target == "*" || project != "" && inFamily(project, target)) {
			return true
		}
	}
	return false
}

func (p Principal) scopeError(capability, project string) error {
	what := "make cluster-wide changes (nodes, resources, machines, fabric, data, hardware)"
	switch capability {
	case store.ScopeProjects:
		what = fmt.Sprintf("change project %q", project)
	case store.ScopeServices:
		what = fmt.Sprintf("reach the services of project %q", project)
	}
	has := "the default of its role"
	if p.Scopes != nil {
		has = "scopes [" + strings.Join(*p.Scopes, " ") + "]"
	}
	return fmt.Errorf("%w: token %s may not %s (it has %s)", ErrForbidden, p.Name, what, has)
}

func mayChange(r *http.Request, project string) error {
	p := principalOf(r)
	if p.may(store.ScopeProjects, project) {
		return nil
	}
	return p.scopeError(store.ScopeProjects, project)
}

var (
	projectsInBody = map[string]bool{"/api/projects": true, "/api/sources": true, "/api/executions": true, "/api/data/imports": true}
	projectsByID   = map[string]func(*Server, *http.Request) (string, error){
		"/api/executions/{id}/withdraw": func(s *Server, r *http.Request) (string, error) {
			return s.Store.ProjectOfExecution(r.Context(), r.PathValue("id"))
		},
		"/api/scopes/{id}/pause": func(s *Server, r *http.Request) (string, error) {
			return s.Store.ProjectOfScope(r.Context(), r.PathValue("id"))
		},
		"/api/scopes/{id}/resume": func(s *Server, r *http.Request) (string, error) {
			return s.Store.ProjectOfScope(r.Context(), r.PathValue("id"))
		},
	}
)

func (s *Server) scoped(pattern, role string, next http.HandlerFunc) http.HandlerFunc {
	method, route, _ := strings.Cut(pattern, " ")
	check := func(capability string, project func(*http.Request) (string, error)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if p := principalOf(r); p.Scopes == nil {
				if !p.may(capability, "") {
					writeError(w, p.scopeError(capability, r.PathValue("project")))
					return
				}
				next(w, r)
				return
			}
			name, err := project(r)
			if err != nil {
				writeError(w, err)
				return
			}
			if p := principalOf(r); !p.may(capability, name) {
				writeError(w, p.scopeError(capability, name))
				return
			}
			next(w, r)
		}
	}
	fromPath := func(r *http.Request) (string, error) { return r.PathValue("project"), nil }
	switch {
	case strings.HasPrefix(route, servicesRoute):
		return check(store.ScopeServices, fromPath)
	case role == roleAdmin && (method == http.MethodGet || method == http.MethodHead):
		return check(store.ScopeCluster, func(*http.Request) (string, error) { return "", nil })
	case role != roleAdmin || method == http.MethodGet || method == http.MethodHead || projectsInBody[route]:
		return next
	case strings.Contains(route, "{project}"):
		return check(store.ScopeProjects, fromPath)
	case projectsByID[route] != nil:
		resolve := projectsByID[route]
		return check(store.ScopeProjects, func(r *http.Request) (string, error) { return resolve(s, r) })
	default:
		return check(store.ScopeCluster, func(*http.Request) (string, error) { return "", nil })
	}
}

const (
	reasonHeader  = "X-Kairo-Reason"
	sessionHeader = "X-Kairo-Session"
	harnessHeader = "X-Kairo-Harness"
	modelHeader   = "X-Kairo-Model"
	effortHeader  = "X-Kairo-Effort"
	callerHeader  = "X-Kairo-Caller"
	callerLimit   = 16 << 10
)

func callerOf(r *http.Request) json.RawMessage {
	value := strings.TrimSpace(r.Header.Get(callerHeader))
	if value == "" || len(value) > callerLimit*4/3+4 {
		return nil
	}
	body, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || len(body) > callerLimit || !json.Valid(body) {
		return nil
	}
	var probe map[string]any
	if json.Unmarshal(body, &probe) != nil {
		return nil
	}
	clean, err := json.Marshal(probe)
	if err != nil || len(clean) > callerLimit {
		return nil
	}
	return clean
}

var (
	ErrReasonNeeded  = errors.New("a change made by an AI agent needs a reason")
	ErrAgentUnnamed  = errors.New("a change made by an AI agent needs its harness, model, effort and session")
	ErrAuditDown     = errors.New("the audit log cannot be written, so a change made by an AI agent is refused")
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
	p.Scopes = value.Scopes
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
		if p.Role == roleAdmin || p.Role == roleRead {
			p.Caller = callerOf(r)
			p.ByAgent = callerAgent(p.Caller)
		}
		next(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, p)))
	}
}

func actorOr(r *http.Request, actor string) string {
	p := principalOf(r)
	if p.agent() {
		return p.Name + " (agent for " + p.OnBehalfOf + ")"
	}
	if p.ByAgent != "" {
		return p.Name + " (" + p.ByAgent + ")"
	}
	if strings.TrimSpace(actor) != "" {
		return actor
	}
	return p.Name
}

func agentUnsaid(p Principal, reason, harness, model, effort, session string) error {
	if !p.needsReason() {
		return nil
	}
	var missing []string
	for _, f := range []struct{ name, value, header, env string }{
		{"a reason", reason, reasonHeader, "KAIRO_REASON"},
		{"its harness", harness, harnessHeader, "KAIRO_HARNESS, or kairo run under the agent"},
		{"its model", model, modelHeader, "KAIRO_MODEL"},
		{"its effort", effort, effortHeader, "KAIRO_EFFORT"},
		{"its session", session, sessionHeader, "KAIRO_SESSION"},
	} {
		if f.value == "" {
			missing = append(missing, fmt.Sprintf("%s (the %s header; kairo sends %s)", f.name, f.header, f.env))
		}
	}
	if len(missing) == 0 {
		return nil
	}
	err := ErrAgentUnnamed
	if reason == "" {
		err = ErrReasonNeeded
	}
	return fmt.Errorf("%w: missing %s", err, strings.Join(missing, ", "))
}

func auditValue(r *http.Request, header string) (string, error) {
	value, err := auditText(header, strings.TrimSpace(r.Header.Get(header)))
	if strings.EqualFold(value, "null") || strings.EqualFold(value, "undefined") {
		value = ""
	}
	return value, err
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
		reason, rerr := auditValue(r, reasonHeader)
		session, serr := auditValue(r, sessionHeader)
		harness, herr := auditValue(r, harnessHeader)
		model, merr := auditValue(r, modelHeader)
		effort, eerr := auditValue(r, effortHeader)
		if p.ByAgent != "" {
			harness = p.ByAgent
		}
		entry := store.AuditEntry{TokenID: p.TokenID, Principal: p.Name, Kind: p.Kind, Method: r.Method, Route: route, Path: strings.ToValidUTF8(r.URL.Path, "\uFFFD"), Caller: p.Caller}
		if entry.Kind == "" {
			entry.Kind = store.TokenHuman
		}
		if p.OnBehalfOf != "" {
			entry.OnBehalfOf = &p.OnBehalfOf
		}
		for _, f := range []struct {
			value string
			field **string
		}{{session, &entry.Session}, {reason, &entry.Reason}, {harness, &entry.Harness}, {model, &entry.Model}, {effort, &entry.Effort}} {
			if f.value != "" {
				value := f.value
				*f.field = &value
			}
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
		refused := errors.Join(rerr, serr, herr, merr, eerr)
		if refused == nil {
			refused = agentUnsaid(p, reason, harness, model, effort, session)
		}
		if refused != nil {
			writeError(sw, refused)
			entry.Status = sw.status
			if err := s.Store.RecordAudit(ctx, entry); err != nil {
				logger.Warn("audit entry of a refused change not recorded", "principal", p.Name, "route", pattern, "path", entry.Path, "error", err)
			}
			return
		}
		id, err := s.Store.BeginAudit(ctx, entry)
		if err != nil {
			logger.Warn("audit entry not recorded", "principal", p.Name, "route", pattern, "path", entry.Path, "error", err)
			if p.needsReason() {
				writeError(w, fmt.Errorf("%w: %v", ErrAuditDown, err))
				return
			}
		}
		if id != 0 {
			defer func() {
				status := sw.status
				failed := recover()
				if failed != nil {
					status = http.StatusInternalServerError
				}
				after, done := auditCtx()
				defer done()
				if err := s.Store.FinishAudit(after, id, status); err != nil {
					logger.Warn("audit entry's outcome not recorded", "id", id, "principal", p.Name, "route", pattern, "status", status, "error", err)
				}
				if failed != nil {
					panic(failed)
				}
			}()
		}
		next(sw, r)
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
	if p.Scopes != nil {
		body["scopes"] = *p.Scopes
	}
	if p.Worker != nil {
		body["attempt_id"] = p.Worker.AttemptID
	}
	writeJSON(w, http.StatusOK, body)
}
