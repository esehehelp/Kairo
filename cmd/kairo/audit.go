package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"

	"kairo/internal/store"
)

func callerRoot(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	var info callerInfo
	if json.Unmarshal(raw, &info) != nil {
		return ""
	}
	if info.Root == nil {
		return fmt.Sprintf("pid %d", info.PID)
	}
	name := info.Root.Name
	if stem := processStem(name); stem != "" && strings.Contains(strings.ToLower(name), ".exe.") {
		name = stem + ".exe"
	}
	if info.Root.Agent != "" {
		name = info.Root.Agent + " (" + name + ")"
	}
	out := fmt.Sprintf("%s %d", name, info.Root.PID)
	if info.RootKind != "" && info.RootKind != "agent" {
		out += " " + info.RootKind
		if info.Host != "" {
			out += " in " + info.Host
		}
	}
	return printable(out)
}

func auditAgent(e store.AuditEntry) string {
	if e.Harness == nil && e.Model == nil && e.Effort == nil && e.Session == nil {
		return "-"
	}
	parts := make([]string, 0, 4)
	for _, v := range []*string{e.Harness, e.Model, e.Effort} {
		if v == nil {
			parts = append(parts, "-")
		} else {
			parts = append(parts, printable(*v))
		}
	}
	session := "-"
	if e.Session != nil {
		session = printable(*e.Session)
	}
	return strings.Join(parts, " ") + " [" + session + "]"
}

func printable(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) {
			return -1
		}
		return r
	}, s)
}

func auditCommand(args []string) error {
	fs := newFlags("audit")
	apiURL := apiFlag(fs)
	since := fs.String("since", "24h", "how far back: a duration (24h) or an RFC 3339 time")
	principal := fs.String("principal", "", "only the changes of this token, or of the agents acting for this person")
	limit := fs.Int("limit", 100, "at most this many entries, newest first")
	asJSON := fs.Bool("json", false, "print JSON")
	positional, err := parseFlags(fs, leafArgs(args))
	if err != nil {
		return err
	}
	if len(positional) != 0 {
		return usageError("audit takes no positional arguments")
	}
	client, err := newAPIClient(*apiURL)
	if err != nil {
		return err
	}
	q := url.Values{"since": {*since}, "limit": {strconv.Itoa(*limit)}}
	if *principal != "" {
		q.Set("principal", *principal)
	}
	path := "/api/audit?" + q.Encode()
	if *asJSON {
		return client.print(http.MethodGet, path, nil)
	}
	var got struct {
		Entries []store.AuditEntry `json:"entries"`
	}
	if err := client.callJSON(http.MethodGet, path, nil, &got); err != nil {
		return err
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "AT\tBY\tAGENT\tCHANGE\tSTATUS\tREASON")
	for _, e := range got.Entries {
		by := e.Principal
		if e.OnBehalfOf != nil {
			by += " (agent for " + *e.OnBehalfOf + ")"
		}
		if root := callerRoot(e.Caller); root != "" {
			by += " <- " + root
		}
		reason := "-"
		if e.Reason != nil {
			reason = printable(*e.Reason)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s %s\t%d\t%s\n", e.At, printable(by), auditAgent(e), e.Method, printable(e.Path), e.Status, reason)
	}
	return w.Flush()
}
