package api

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"kairo/internal/store"
)

func TestWaitTimesAreReadOverASpan(t *testing.T) {
	d := newTestDaemon(t, false)
	read := d.token(t, "dashboard", store.RoleRead, "")
	status, raw := d.call(t, http.MethodGet, "/api/waits", read, nil)
	var body struct {
		Since string           `json:"since"`
		Until string           `json:"until"`
		Waits []store.WaitTime `json:"waits"`
	}
	if status != http.StatusOK || json.Unmarshal(raw, &body) != nil || body.Waits == nil || body.Since == "" || body.Until == "" {
		t.Fatalf("%d %s", status, raw)
	}
	since, _ := time.Parse(time.RFC3339Nano, body.Since)
	until, _ := time.Parse(time.RFC3339Nano, body.Until)
	if until.Sub(since) != defaultWaitSpan {
		t.Fatalf("span %s to %s", body.Since, body.Until)
	}
	end := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Second)
	status, raw = d.call(t, http.MethodGet, "/api/waits?until="+end.Format(time.RFC3339), read, nil)
	if status != http.StatusOK || json.Unmarshal(raw, &body) != nil {
		t.Fatalf("a span ending two days ago: %d %s", status, raw)
	}
	since, _ = time.Parse(time.RFC3339Nano, body.Since)
	until, _ = time.Parse(time.RFC3339Nano, body.Until)
	if !until.Equal(end) || until.Sub(since) != defaultWaitSpan {
		t.Fatalf("a span ending two days ago: %s to %s", body.Since, body.Until)
	}
	status, raw = d.call(t, http.MethodGet, "/api/waits?since=yesterday", read, nil)
	expectError(t, "a since that is no time", status, raw, http.StatusBadRequest, "bad_request")
}
