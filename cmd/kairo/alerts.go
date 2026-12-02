package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"kairo/internal/instant"
	"kairo/internal/store"
)

var alertsOut io.Writer = os.Stderr

func printAlerts(client *apiClient) {
	status, payload, err := client.do(http.MethodGet, "/api/alerts", nil)
	if err != nil || status != http.StatusOK {
		return
	}
	var body struct {
		Alerts []store.ControlAlert `json:"alerts"`
	}
	if json.Unmarshal(payload, &body) != nil {
		return
	}
	for _, a := range body.Alerts {
		since := a.Since
		if t, ok := instant.Parse(a.Since); ok {
			since = t.Local().Format(time.DateTime)
		}
		where := a.NodeID
		if where == "" {
			where = a.Subject
		}
		fmt.Fprintf(alertsOut, "WARNING %s on %s since %s: %s\n", a.Kind, where, since, a.Message)
	}
}
