package api

import (
	"net/http"
)

func (s *Server) listSecrets(w http.ResponseWriter, r *http.Request) {
	list, err := s.Store.ListSecrets(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"secrets": list})
}

func (s *Server) putSecret(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name     string            `json:"name"`
		Projects []string          `json:"projects"`
		Files    map[string][]byte `json:"files"`
	}
	if err := decodeUpTo(r, &body, 2<<20); err != nil {
		writeError(w, err)
		return
	}
	sec, err := s.Store.PutSecret(r.Context(), body.Name, body.Projects, body.Files, actorOr(r, ""))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, sec)
}

func (s *Server) removeSecret(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.RemoveSecret(r.Context(), r.PathValue("name"), actorOr(r, "")); err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}
