package api

import (
	"errors"
	"net/http"
	"strconv"

	"kairo/internal/store"
)

func (s *Server) importData(w http.ResponseWriter, r *http.Request) {
	var body store.ImportRequest
	if err := decode(r, &body); err != nil {
		writeError(w, err)
		return
	}
	if err := mayChange(r, body.Project); err != nil {
		writeError(w, err)
		return
	}
	objects, err := s.Store.ImportData(r.Context(), body)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"objects": objects})
}

func (s *Server) dropData(w http.ResponseWriter, r *http.Request) {
	var body store.DropRequest
	if err := decode(r, &body); err != nil {
		writeError(w, err)
		return
	}
	objects, err := s.Store.DropData(r.Context(), body, actorOr(r, ""))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"objects": objects})
}

func (s *Server) releaseSources(w http.ResponseWriter, r *http.Request) {
	var body store.ReleaseRequest
	if err := decode(r, &body); err != nil {
		writeError(w, err)
		return
	}
	sources, err := s.Store.ReleaseSources(r.Context(), body, actorOr(r, ""))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sources": sources})
}

func (s *Server) forgetStore(w http.ResponseWriter, r *http.Request) {
	var body store.ForgetRequest
	if err := decode(r, &body); err != nil {
		writeError(w, err)
		return
	}
	result, err := s.Store.ForgetStore(r.Context(), body, actorOr(r, ""))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) cancelImport(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.CancelImport(r.Context(), r.PathValue("id"), actorOr(r, "")); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) listDataObjects(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := store.DataObjectFilter{Project: q.Get("project"), Kind: q.Get("kind"), Task: q.Get("task"), Execution: q.Get("execution"), Before: q.Get("before")}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 10000 {
			writeError(w, errors.New("limit is a number from 1 to 10000"))
			return
		}
		filter.Limit = n
	}
	objects, next, err := s.Store.DataObjectsPage(r.Context(), filter)
	if err != nil {
		writeError(w, err)
		return
	}
	var more *string
	if next != "" {
		more = &next
	}
	writeJSON(w, http.StatusOK, map[string]any{"objects": objects, "next": more})
}

func (s *Server) listDataValues(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := store.DataValuesFilter{Store: q.Get("store"), Project: q.Get("project")}
	if v := q.Get("simulate_free"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			writeError(w, errors.New("simulate_free is a non-negative byte count"))
			return
		}
		filter.SimulateFree = n
	}
	res, err := s.Store.DataValues(r.Context(), filter)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) listDataRoutes(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := store.DataRoutesFilter{
		Store:   q.Get("store"),
		Project: q.Get("project"),
		Lane:    q.Get("lane"),
	}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			writeError(w, errors.New("limit is a non-negative integer"))
			return
		}
		filter.Limit = n
	}
	res, err := s.Store.DataRoutes(r.Context(), filter)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) getDataPlacement(w http.ResponseWriter, r *http.Request) {
	node := r.URL.Query().Get("node")
	if node == "" {
		writeError(w, errors.New("node is required"))
		return
	}
	placement, err := s.Store.DataPlacement(r.Context(), r.PathValue("id"), node)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, placement)
}

func (s *Server) fetchData(w http.ResponseWriter, r *http.Request) {
	var body store.FetchRequest
	if err := decode(r, &body); err != nil {
		writeError(w, err)
		return
	}
	objects, err := s.Store.FetchData(r.Context(), body)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"objects": objects})
}
