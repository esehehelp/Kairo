package api

import (
	"fmt"
	"net/http"
	"time"
)

func (s *Server) listServiceFlows(w http.ResponseWriter, r *http.Request) {
	since := time.Now().Add(-24 * time.Hour)
	if v := r.URL.Query().Get("since"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			since = time.Now().Add(-d)
		} else if t, err := time.Parse(time.RFC3339, v); err == nil {
			since = t
		} else {
			writeError(w, fmt.Errorf("since %q is neither a duration nor an RFC 3339 time", v))
			return
		}
	}
	flows, err := s.Store.ListServiceFlows(r.Context(), since)
	if err != nil {
		writeError(w, err)
		return
	}
	lan, err := s.Store.ListLANFlows(r.Context(), since)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flows": flows, "lan": lan})
}
