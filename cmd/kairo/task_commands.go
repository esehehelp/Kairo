package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"kairo/internal/id"
	"kairo/internal/store"
)

type taskRef struct {
	project, queue, task string
}

func parseTaskRef(command string, positional []string) (taskRef, error) {
	switch len(positional) {
	case 2:
		return taskRef{project: positional[0], task: positional[1]}, nil
	case 3:
		return taskRef{project: positional[0], queue: positional[1], task: positional[2]}, nil
	}
	return taskRef{}, usageError("%s requires PROJECT [QUEUE] TASK", command)
}

func (r taskRef) notFound() error {
	return fmt.Errorf("task %s not found in project %s; give PROJECT QUEUE TASK for tasks submitted without a ProjectSpec", r.task, r.project)
}

func (r *taskRef) resolveQueue(client *apiClient) error {
	if r.queue != "" {
		return nil
	}
	resp, err := fetchProject(client, r.project, projectQuery{tasks: []string{r.task}})
	if notFound(err) {
		return r.notFound()
	}
	if err != nil {
		return err
	}
	for _, t := range resp.Project.Tasks {
		if t.Name == r.task {
			r.queue = t.Queue
			return nil
		}
	}
	return r.notFound()
}

func (r taskRef) path() string {
	return "/api/projects/" + url.PathEscape(r.project) + "/tasks/" + url.PathEscape(r.task)
}

func fetchTask(client *apiClient, ref taskRef) (*taskDetail, []byte, error) {
	payload, err := client.call(http.MethodGet, ref.path(), nil)
	if notFound(err) {
		return nil, nil, fmt.Errorf("%w (%v)", ref.notFound(), err)
	}
	if err != nil {
		return nil, nil, err
	}
	var wire struct {
		Task taskDetail `json:"task"`
	}
	if err := json.Unmarshal(payload, &wire); err != nil {
		return nil, nil, fmt.Errorf("decode task: %w", err)
	}
	return &wire.Task, payload, nil
}

func sinceStamp(value string) (string, error) {
	if value == "" {
		return "", nil
	}
	if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return t.UTC().Format(time.RFC3339), nil
	}
	d, err := time.ParseDuration(value)
	if err != nil && strings.HasSuffix(value, "d") {
		var days int
		if days, err = strconv.Atoi(strings.TrimSuffix(value, "d")); err == nil {
			d = time.Duration(days) * 24 * time.Hour
		}
	}
	if err != nil || d < 0 {
		return "", usageError("--since %q: want a duration (90m, 24h, 3d) or an RFC 3339 time", value)
	}
	return nowFunc().Add(-d).UTC().Format(time.RFC3339), nil
}

func taskList(args []string) error {
	fs := newFlags("task list")
	api := apiFlag(fs)
	state := fs.String("state", "", "only tasks in these states (comma separated: "+strings.Join(store.TaskStates, ",")+")")
	match := fs.String("match", "", "only tasks whose name starts with PREFIX")
	live := fs.Bool("live", false, "only pending and running tasks")
	since := fs.String("since", "", "only tasks updated since DURATION ago (90m, 24h, 3d) or an RFC 3339 time")
	all := fs.Bool("all", false, "every task (default without filters: live ones and those updated in the last 24h)")
	asJSON := fs.Bool("json", false, "print the filtered API response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("task list requires PROJECT")
	}
	project := positional[0]
	q := projectQuery{match: *match, states: splitList(*state), live: *live, raw: *asJSON}
	if q.since, err = sinceStamp(*since); err != nil {
		return err
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	if !*asJSON {
		printAlerts(client)
	}
	var resp *projectResponse
	if *all || len(q.states) > 0 || q.live || q.since != "" {
		resp, err = fetchProject(client, project, q)
	} else {
		resp, err = fetchLiveAndRecent(client, project, q, nowFunc().Add(-24*time.Hour))
	}
	if notFound(err) {
		return fmt.Errorf("project %s not found (%v)", project, err)
	}
	if err != nil {
		return err
	}
	sortTasks(resp.Project.Tasks)
	if *asJSON {
		body, err := resp.json()
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(append(body, '\n'))
		return err
	}
	now := nowFunc()
	if len(resp.Project.Tasks) > 0 {
		rows := []string{"NAME\tQUEUE\tSTATE\tEXEC\tSTARTED\tELAPSED\tNOTE"}
		for _, t := range resp.Project.Tasks {
			exec, started := "-", "-"
			if e := t.latest(); e != nil {
				exec = "#" + strconv.Itoa(e.Ordinal)
				if at, ok := e.startedAt(); ok {
					started = shortTime(at)
				}
			}
			rows = append(rows, strings.Join([]string{t.Name, t.Queue, t.State, exec, started, dash(elapsed(t, now)), taskNote(t)}, "\t"))
		}
		if err := writeTable(os.Stdout, rows); err != nil {
			return err
		}
	} else {
		fmt.Println("no tasks match (--all shows every task)")
	}
	counts := resp.Project.StateCounts
	if counts == nil {
		counts = countStates(resp.Project.Tasks)
	}
	name := resp.Project.Name
	if name == "" {
		name = project
	}
	fmt.Printf("%s: %s (%d shown)\n", name, stateSummary(counts), len(resp.Project.Tasks))
	return nil
}

func writeTable(w io.Writer, rows []string) error {
	var buf bytes.Buffer
	tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
	for _, row := range rows {
		fmt.Fprintln(tw, row)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	var out bytes.Buffer
	for _, line := range strings.SplitAfter(buf.String(), "\n") {
		if strings.HasSuffix(line, "\n") {
			line = strings.TrimRight(line[:len(line)-1], " ") + "\n"
		}
		out.WriteString(line)
	}
	_, err := w.Write(out.Bytes())
	return err
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func sortTasks(tasks []taskStatus) {
	rank := func(state string) int {
		switch state {
		case "running":
			return 0
		case "pending":
			return 1
		}
		return 2
	}
	sort.SliceStable(tasks, func(i, j int) bool {
		a, b := tasks[i], tasks[j]
		if rank(a.State) != rank(b.State) {
			return rank(a.State) < rank(b.State)
		}
		if rank(a.State) == 2 && a.UpdatedAt != b.UpdatedAt {
			ta, _ := parseStamp(&a.UpdatedAt)
			tb, _ := parseStamp(&b.UpdatedAt)
			return ta.After(tb)
		}
		return a.Name < b.Name
	})
}

func taskShow(args []string) error {
	fs := newFlags("task show")
	api := apiFlag(fs)
	asJSON := fs.Bool("json", false, "print the API response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	ref, err := parseTaskRef("task show", positional)
	if err != nil {
		return err
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	task, payload, err := fetchTask(client, ref)
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	renderTask(os.Stdout, ref.project, task, nowFunc())
	return nil
}

func taskCancel(args []string) error {
	fs := newFlags("task cancel")
	api := apiFlag(fs)
	dryRun := fs.Bool("dry-run", false, "list what would be withdrawn")
	actor := fs.String("actor", defaultActor(), "audit actor")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	ref, err := parseTaskRef("task cancel", positional)
	if err != nil {
		return err
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	var result store.CancelResult
	err = client.callJSON(http.MethodPost, ref.path()+"/cancel", map[string]any{"actor": *actor, "dry_run": *dryRun}, &result)
	switch {
	case routeMissing(err):
		fmt.Fprintf(os.Stderr, "kairo: the daemon does not know task cancel: %s; withdrawing the task's executions instead\n", olderDaemonHint())
		if err := ref.resolveQueue(client); err != nil {
			return err
		}
		return withdrawTaskExecutions(client, ref, *dryRun)
	case notFound(err) && ref.queue != "":
		return withdrawTaskExecutions(client, ref, *dryRun)
	case notFound(err):
		return fmt.Errorf("%w (%v)", ref.notFound(), err)
	case err != nil:
		return err
	}
	if result.Task == "" {
		result.Task = ref.task
	}
	for _, execution := range result.Withdrawn {
		if *dryRun {
			fmt.Println("would withdraw", execution)
		} else {
			fmt.Println("withdrawn", execution)
		}
	}
	for _, execution := range result.Stopping {
		if *dryRun {
			fmt.Println("would stop", execution)
		} else {
			fmt.Println("stopping", execution)
		}
	}
	if *dryRun {
		fmt.Println("would cancel", result.Task)
	} else {
		fmt.Println("cancelled", result.Task)
	}
	return nil
}

func withdrawTaskExecutions(client *apiClient, ref taskRef, dryRun bool) error {
	query := url.Values{"project": {ref.project}, "queue": {ref.queue}, "task": {ref.task}, "limit": {"1000"}}
	var listed struct {
		Executions []struct {
			ID        string  `json:"id"`
			State     string  `json:"state"`
			StartedAt *string `json:"started_at"`
		} `json:"executions"`
	}
	if err := client.callJSON(http.MethodGet, withQuery("/api/executions", query), nil, &listed); err != nil {
		return err
	}
	var todo []string
	for _, e := range listed.Executions {
		if e.State == "terminal" {
			continue
		}
		if e.StartedAt != nil || e.State == "started" {
			return fmt.Errorf("execution %s of %s/%s/%s is running (%s); pause the task first, or end it with `task pause --force`", e.ID, ref.project, ref.queue, ref.task, e.State)
		}
		todo = append(todo, e.ID)
	}
	if len(todo) == 0 {
		fmt.Println("nothing to withdraw")
		return nil
	}
	for _, id := range todo {
		if dryRun {
			fmt.Println("would withdraw", id)
			continue
		}
		if _, err := client.call(http.MethodPost, "/api/executions/"+url.PathEscape(id)+"/withdraw", nil); err != nil {
			return fmt.Errorf("withdraw %s: %w", id, err)
		}
		fmt.Println("withdrawn", id)
	}
	return nil
}

func taskRerun(args []string) error {
	fs := newFlags("task rerun")
	api := apiFlag(fs)
	actor := fs.String("actor", defaultActor(), "audit actor")
	requestID := fs.String("request-id", id.New("cli"), "idempotency request ID")
	fromCheckpoint := fs.String("from-checkpoint", "", "go on from a checkpoint the task published: latest, or a checkpoint command's id (a succeeded task goes on only so)")
	source := fs.String("source", "", "run in another snapshot of the task's source: current (the latest apply's), or a snapshot id")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	ref, err := parseTaskRef("task rerun", positional)
	if err != nil {
		return err
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	var result store.RerunResult
	body := map[string]string{"actor": *actor, "request_id": *requestID}
	if *fromCheckpoint != "" {
		body["from_checkpoint"] = *fromCheckpoint
	}
	if *source != "" {
		body["source"] = *source
	}
	err = client.callJSON(http.MethodPost, ref.path()+"/rerun", body, &result)
	if notFound(err) {
		return fmt.Errorf("%w (%v)", ref.notFound(), err)
	}
	if err != nil {
		return err
	}
	if result.Task == "" {
		result.Task = ref.task
	}
	fmt.Printf("rerun %s (execution #%d)\n", result.Task, result.Ordinal)
	if cp := result.FromCheckpoint; cp != nil {
		fmt.Printf("from checkpoint %s (command %s) on %s\n", cp.ContinuationRef, cp.CommandID, cp.Node)
	} else if *fromCheckpoint != "" {
		return fmt.Errorf("the daemon ignored --from-checkpoint (it is older than this CLI): the rerun runs from the start")
	}
	if result.SourceSnapshot != "" {
		fmt.Printf("in snapshot %s\n", result.SourceSnapshot)
	} else if *source != "" {
		return fmt.Errorf("the daemon ignored --source (it is older than this CLI): the rerun runs in the task's own snapshot")
	}
	for _, name := range result.Unblocked {
		fmt.Println("unblocked", name)
	}
	for _, gate := range result.Paused {
		text := "the " + gate.Scope + " is paused"
		if gate.ClosedBy != "" {
			text += " (by " + gate.ClosedBy + ")"
		}
		resume := "kairo task resume " + ref.project + " " + ref.task
		switch gate.Scope {
		case "project":
			resume = "kairo project resume " + ref.project
		case "queue":
			queue := ref.queue
			if queue == "" {
				queue = "QUEUE"
			}
			resume = "kairo queue resume " + ref.project + " " + queue
		}
		fmt.Printf("%s: the rerun waits until %s\n", text, resume)
	}
	return nil
}

func taskCheckpoint(args []string) error {
	fs := newFlags("task checkpoint")
	api := apiFlag(fs)
	wait := fs.Bool("wait", false, "wait until each attempt has published its checkpoint and its run snapshot is packed, and print both, with the snapshot's files")
	timeout := fs.Duration("timeout", 30*time.Minute, "how long --wait waits")
	actor := fs.String("actor", defaultActor(), "audit actor")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	ref, err := parseTaskRef("task checkpoint", positional)
	if err != nil {
		return err
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	var result store.CheckpointResult
	err = client.callJSON(http.MethodPost, ref.path()+"/checkpoint", map[string]any{"actor": *actor}, &result)
	switch {
	case routeMissing(err):
		return fmt.Errorf("the daemon does not know task checkpoint: %s", olderDaemonHint())
	case notFound(err):
		return fmt.Errorf("%w (%v)", ref.notFound(), err)
	case err != nil:
		return err
	}
	for _, command := range result.Commands {
		fmt.Println("checkpoint requested", command)
	}
	if !*wait {
		return nil
	}
	deadline := time.Now().Add(*timeout)
	pending := append([]string(nil), result.Commands...)
	snapshotted := map[string]bool{}
	told := map[string]string{}
	failed := false
	for len(pending) > 0 {
		var still []string
		for _, commandID := range pending {
			var command store.Command
			if err := client.callJSON(http.MethodGet, "/api/commands/"+url.PathEscape(commandID), nil, &command); err != nil {
				return err
			}
			switch command.State {
			case "checkpointed":
				if !snapshotted[commandID] {
					var body struct {
						ContinuationRef string `json:"continuation_ref"`
					}
					_ = json.Unmarshal(command.Payload, &body)
					fmt.Println("checkpoint", commandID, body.ContinuationRef)
					snapshotted[commandID] = true
				}
				if !printCheckpointSnapshot(client, ref.project, command, told) {
					still = append(still, commandID)
				}
			case "rejected":
				fmt.Println("checkpoint rejected", commandID, string(command.Payload))
				failed = true
			default:
				still = append(still, commandID)
			}
		}
		pending = still
		if len(pending) == 0 {
			break
		}
		if time.Now().After(deadline) {
			fmt.Fprintln(os.Stderr, "kairo: timed out waiting for", strings.Join(pending, ", "))
			os.Exit(2)
		}
		time.Sleep(2 * time.Second)
	}
	if failed {
		return fmt.Errorf("an attempt refused the checkpoint")
	}
	return nil
}

func printCheckpointSnapshot(client *apiClient, project string, command store.Command, told map[string]string) bool {
	snap := command.Snapshot
	switch {
	case command.InSnapshotOf != nil:
		fmt.Printf("snapshot: none of its own; its output is in checkpoint %s's snapshot %s (%s)\n", command.InSnapshotOf.CommandID, command.InSnapshotOf.ObjectID, command.InSnapshotOf.Name)
		return true
	case snap == nil && command.AttemptEnded:
		fmt.Println("snapshot: none; the attempt ended before a run snapshot was ordered for this checkpoint")
		return true
	case snap == nil:
		return false
	case snap.Dropped || snap.State == "packed" && snap.Files != nil && *snap.Files == 0:
		fmt.Printf("snapshot %s %s: no file changed since the run's previous snapshot\n", snap.ObjectID, snap.Name)
		return true
	case snap.State != "packed":
		if snap.Problem != "" && told[command.ID] != snap.Problem {
			fmt.Printf("snapshot %s %s: not packed yet: %s\n", snap.ObjectID, snap.Name, snap.Problem)
			told[command.ID] = snap.Problem
		}
		return false
	}
	fmt.Printf("snapshot %s %s: the files changed since the run's previous snapshot\n", snap.ObjectID, snap.Name)
	path := "/api/projects/" + url.PathEscape(project) + "/object-files?" + url.Values{"object": {snap.ObjectID}}.Encode()
	status, payload, err := client.do(http.MethodGet, path, nil)
	var list store.ObjectFileList
	switch {
	case err != nil:
		fmt.Println("  its file list could not be read:", err)
	case status != http.StatusOK && status != http.StatusAccepted:
		fmt.Println("  its file list could not be read:", httpError(status, payload))
	case json.Unmarshal(payload, &list) != nil:
		fmt.Println("  its file list could not be read")
	case list.Reading != "":
		fmt.Printf("  its file list: %s; task show and data list name it until then\n", list.Reading)
	default:
		for _, f := range list.Files {
			fmt.Printf("  %s  %s\n", f.Path, byteSize(f.Bytes))
		}
	}
	return true
}
