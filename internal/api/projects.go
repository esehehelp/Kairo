package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"kairo/internal/orchestration"
	"kairo/internal/store"
)

func (s *Server) applyProject(w http.ResponseWriter, r *http.Request) {
	var manifest orchestration.Manifest
	if err := decodeUpTo(r, &manifest, 64<<20); err != nil {
		writeError(w, err)
		return
	}
	validated, err := orchestration.Normalize(manifest)
	if err != nil {
		writeError(w, err)
		return
	}
	if err := mayChange(r, validated.Manifest.Project.Name); err != nil {
		writeError(w, err)
		return
	}
	if err := validated.Manifest.EveryTaskInAnImage(); err != nil {
		writeError(w, err)
		return
	}
	if err := validated.Manifest.PlacementNamed(); err != nil {
		writeError(w, err)
		return
	}
	if len(validated.Manifest.SpecFiles) == 0 {
		writeError(w, errors.New("this apply names no spec file it was read from (apply with a kairo CLI that sends them)"))
		return
	}
	applied, err := s.Store.ApplyProject(r.Context(), validated)
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusCreated
	if applied.Idempotent {
		code = http.StatusOK
	}
	body := map[string]any{
		"project":          validated.Manifest.Project.Name,
		"spec_digest":      validated.Digest,
		"idempotent":       applied.Idempotent,
		"created":          applied.Created,
		"unchanged":        applied.Unchanged,
		"kept_as_declared": applied.KeptDeclared,
	}
	if len(applied.Rebuilt) > 0 {
		body["rebuilt"] = applied.Rebuilt
	}
	if len(applied.OnFailure) > 0 {
		body["on_failure_changed"] = applied.OnFailure
	}
	if len(applied.Warnings) > 0 {
		body["warnings"] = applied.Warnings
	}
	if plans, err := s.Store.StreamPlans(r.Context(), validated.Manifest); err == nil && len(plans) > 0 {
		body["stream_plans"] = plans
	}
	writeJSON(w, code, body)
}

func (s *Server) projectSpecFiles(w http.ResponseWriter, r *http.Request) {
	files, err := s.Store.ProjectSpecFiles(r.Context(), r.PathValue("project"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"files": files})
}

func (s *Server) controlAlerts(w http.ResponseWriter, r *http.Request) {
	alerts, err := s.Store.ControlAlerts(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"alerts": alerts})
}

func (s *Server) projectObjectFiles(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	list, err := s.Store.ObjectFileList(r.Context(), r.PathValue("project"), q.Get("data"), q.Get("object"))
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusOK
	if list.Reading != "" {
		status = http.StatusAccepted
	}
	writeJSON(w, status, list)
}

func (s *Server) changeProjectSpecFiles(w http.ResponseWriter, r *http.Request) {
	var change store.SpecFilesChange
	if err := decodeUpTo(r, &change, 1<<20); err != nil {
		writeError(w, err)
		return
	}
	files, err := s.Store.ChangeProjectSpecFiles(r.Context(), r.PathValue("project"), change)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"files": files})
}

func (s *Server) getProject(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	filter := store.TaskFilter{Names: query["task"], Prefix: query.Get("match")}
	for _, raw := range query["state"] {
		for _, state := range strings.Split(raw, ",") {
			if state = strings.TrimSpace(state); state != "" {
				filter.States = append(filter.States, state)
			}
		}
	}
	switch live := query.Get("live"); live {
	case "", "0", "false":
	case "1", "true":
		filter.Live = true
	default:
		writeError(w, fmt.Errorf("live must be 1 or 0, not %q", live))
		return
	}
	if since := query.Get("since"); since != "" {
		t, err := time.Parse(time.RFC3339, since)
		if err != nil {
			writeError(w, fmt.Errorf("since must be an RFC 3339 time: %w", err))
			return
		}
		filter.Since = t
	}
	status, err := s.Store.QueryProjectStatus(r.Context(), r.PathValue("project"), filter)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"project": status})
}

func (s *Server) getTask(w http.ResponseWriter, r *http.Request) {
	detail, err := s.Store.GetTaskDetail(r.Context(), r.PathValue("project"), r.PathValue("task"))
	if err != nil {
		writeError(w, err)
		return
	}
	for i := range detail.Executions {
		for j := range detail.Executions[i].Attempts {
			a := &detail.Executions[i].Attempts[j]
			a.StdoutBytes = s.logSize(a.StdoutPath)
			a.StderrBytes = s.logSize(a.StderrPath)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": detail})
}

func (s *Server) cancelTask(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Actor  string `json:"actor"`
		DryRun bool   `json:"dry_run"`
	}
	if err := decodeOptional(r, &body); err != nil {
		writeError(w, err)
		return
	}
	if s.ObserveOnly && !body.DryRun {
		writeError(w, errObserveOnly)
		return
	}
	result, err := s.Store.CancelTask(r.Context(), r.PathValue("project"), r.PathValue("task"), actorOr(r, body.Actor), body.DryRun)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) rerunTask(w http.ResponseWriter, r *http.Request) {
	if s.ObserveOnly {
		writeError(w, errObserveOnly)
		return
	}
	var body struct {
		Actor          string `json:"actor"`
		RequestID      string `json:"request_id"`
		FromCheckpoint string `json:"from_checkpoint"`
		Source         string `json:"source"`
	}
	if err := decodeOptional(r, &body); err != nil {
		writeError(w, err)
		return
	}
	result, err := s.Store.RerunTaskWith(r.Context(), r.PathValue("project"), r.PathValue("task"), actorOr(r, body.Actor), strings.TrimSpace(body.RequestID), store.RerunOptions{FromCheckpoint: body.FromCheckpoint, Source: body.Source})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) checkpointTask(w http.ResponseWriter, r *http.Request) {
	if s.ObserveOnly {
		writeError(w, errObserveOnly)
		return
	}
	var body struct {
		Actor string `json:"actor"`
	}
	if err := decodeOptional(r, &body); err != nil {
		writeError(w, err)
		return
	}
	result, err := s.Store.CheckpointTask(r.Context(), r.PathValue("project"), r.PathValue("task"), actorOr(r, body.Actor))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) getCommand(w http.ResponseWriter, r *http.Request) {
	command, err := s.Store.GetCommand(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, command)
}

func (s *Server) removeProject(w http.ResponseWriter, r *http.Request) {
	var body store.RemoveProjectRequest
	if err := decodeOptional(r, &body); err != nil {
		writeError(w, err)
		return
	}
	if s.ObserveOnly && !body.DryRun {
		writeError(w, errObserveOnly)
		return
	}
	body.Project, body.Actor = r.PathValue("project"), actorOr(r, body.Actor)
	result, err := s.Store.RemoveProject(r.Context(), body)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) mergeProject(w http.ResponseWriter, r *http.Request) {
	var body store.MergeRequest
	if err := decodeOptional(r, &body); err != nil {
		writeError(w, err)
		return
	}
	if s.ObserveOnly && !body.DryRun {
		writeError(w, errObserveOnly)
		return
	}
	body.From, body.Actor = r.PathValue("project"), actorOr(r, body.Actor)
	if err := mayChange(r, body.Into); err != nil {
		writeError(w, err)
		return
	}
	result, err := s.Store.MergeProject(r.Context(), body)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
