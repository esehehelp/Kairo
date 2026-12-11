package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"text/tabwriter"
	"time"

	"kairo/internal/store"
)

type waitReport struct {
	Since string           `json:"since"`
	Until string           `json:"until"`
	Waits []store.WaitTime `json:"waits"`
}

func printWaits(client *apiClient, since time.Time, asJSON bool) error {
	path := "/api/waits?" + url.Values{"since": {since.UTC().Format(time.RFC3339Nano)}}.Encode()
	if asJSON {
		var payload json.RawMessage
		if err := client.callJSON(http.MethodGet, path, nil, &payload); err != nil {
			return err
		}
		_, err := fmt.Fprintln(os.Stdout, string(payload))
		return err
	}
	var report waitReport
	if err := client.callJSON(http.MethodGet, path, nil, &report); err != nil {
		return err
	}
	return renderWaits(os.Stdout, report)
}

func renderWaits(out io.Writer, report waitReport) error {
	if len(report.Waits) == 0 {
		_, err := fmt.Fprintf(out, "no execution waited for admission between %s and %s\n", report.Since, report.Until)
		return err
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "WAITED\tEXECUTIONS\tREASON\tNODE\tPROJECT\tQUEUE")
	for _, x := range report.Waits {
		node := x.Node
		if node == "" {
			node = "-"
		}
		fmt.Fprintf(w, "%s\t%d\t%s\t%s\t%s\t%s\n", compactDuration(time.Duration(x.Seconds*float64(time.Second))), x.Executions, x.Reason, node, x.Project, x.Queue)
	}
	return w.Flush()
}
