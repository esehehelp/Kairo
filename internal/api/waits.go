package api

import (
	"fmt"
	"net/http"
	"time"
)

const defaultWaitSpan = 24 * time.Hour

func (s *Server) waitTimes(w http.ResponseWriter, r *http.Request) {
	until := time.Now().UTC()
	var since time.Time
	for name, target := range map[string]*time.Time{"since": &since, "until": &until} {
		text := r.URL.Query().Get(name)
		if text == "" {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, text)
		if err != nil {
			writeError(w, fmt.Errorf("%s %q is no RFC 3339 time", name, text))
			return
		}
		*target = at
	}
	if since.IsZero() {
		since = until.Add(-defaultWaitSpan)
	}
	waits, err := s.Store.WaitTimes(r.Context(), since, until)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"since": since.UTC().Format(time.RFC3339Nano), "until": until.UTC().Format(time.RFC3339Nano), "waits": waits})
}
