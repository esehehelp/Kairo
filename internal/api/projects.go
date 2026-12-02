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

// applyProject stores a ProjectSpec declaration; the daemon reconciles it.
// The answer names what changed, not the project's whole status.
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
	if err := validated.Manifest.EveryTaskInAnImage(); err != nil {
		writeError(w, err)
		return
	}
	if err := validated.Manifest.PlacementNamed(); err != nil {
		writeError(w, err)
		return
	}
	// a project is declared from files Kairo remembers (issue #51): an apply
	// says which it read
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
	writeJSON(w, code, map[string]any{
		"project":     validated.Manifest.Project.Name,
		"spec_digest": validated.Digest,
		"idempotent":  applied.Idempotent,
		"created":     applied.Created,
		"unchanged":   applied.Unchanged,
		// written the same, the defaults changed since: kept as declared
		"kept_as_declared": applied.KeptDeclared,
	})
}

// projectSpecFiles are the files a project is declared from (kairo project
// files).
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

// changeProjectSpecFiles adds, drops or moves files a project is declared
// from (kairo project files --add, --drop, --move; kairo project split).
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

// getProject is a project's status. Optional filters, all of which must
// match: ?task=NAME (repeatable), ?match=PREFIX, ?state=s1,s2, ?live=1
// (pending or running) and ?since=RFC3339 (updated since). state_counts
// always counts every task.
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

// getTask is one task in detail: its declaration, direct dependencies and
// dependents, admission gates, and every execution with its attempts (and
// their log sizes), gang ranks and what it waits for.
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

// cancelTask ends a task that has not started or is paused (store.CancelTask).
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

// rerunTask runs a failed, stopped, cancelled or blocked task's declaration
// again (store.RerunTask).
func (s *Server) rerunTask(w http.ResponseWriter, r *http.Request) {
	if s.ObserveOnly {
		writeError(w, errObserveOnly)
		return
	}
	var body struct {
		Actor     string `json:"actor"`
		RequestID string `json:"request_id"`
		// FromCheckpoint: "latest" or a checkpoint command's id, to go on
		// from that checkpoint (store.RerunTaskFrom).
		FromCheckpoint string `json:"from_checkpoint"`
		// Source: "current" or a snapshot id, to run in that snapshot of
		// the task's source instead of its own.
		Source string `json:"source"`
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

// checkpointTask asks every running attempt of a task to publish a checkpoint
// and carry on (store.CheckpointTask).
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

// getCommand returns one command (store.GetCommand): its state and the
// payload of its latest acknowledgement.
func (s *Server) getCommand(w http.ResponseWriter, r *http.Request) {
	command, err := s.Store.GetCommand(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, command)
}

// mergeProject merges a project into another (store.MergeProject).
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
	result, err := s.Store.MergeProject(r.Context(), body)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
