package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"

	"kairo/internal/orchestration"
	"kairo/internal/store/data"
)

func projectValidate(args []string) error {
	fs := newFlags("project validate")
	api := apiFlag(fs)
	asJSON := fs.Bool("json", false, "print the normalized tasks as JSON")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) > 1 {
		return usageError("project validate takes one DIR or FILE (default: the current directory)")
	}
	arg := ""
	if len(positional) == 1 {
		arg = positional[0]
	}
	in, err := loadSpec(arg, func() (*apiClient, error) { return newAPIClient(*api) })
	if err != nil {
		return err
	}
	validated, err := readProjectSpec(in)
	if err != nil {
		return err
	}
	external := validated.ExternalDependencies()
	if !*asJSON {
		fmt.Printf("ok %s: %d tasks, digest %s\n", validated.Manifest.Project.Name, len(validated.Manifest.Tasks), shortDigest(validated.Digest))
		if len(external) > 0 {
			fmt.Printf("depends on tasks this file does not declare (the project's, checked when applied): %s\n", strings.Join(external, ", "))
		}
		return nil
	}
	if external == nil {
		external = []string{}
	}
	body, err := json.MarshalIndent(map[string]any{
		"ok":                    true,
		"project":               validated.Manifest.Project.Name,
		"spec_digest":           validated.Digest,
		"tasks":                 validated.Manifest.Tasks,
		"external_dependencies": external,
	}, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	_, err = os.Stdout.Write(body)
	return err
}

func parseSpec(source []byte) (orchestration.Validated, error) {
	manifest, err := orchestration.Decode(source)
	if err != nil {
		return orchestration.Validated{}, err
	}
	if err := resolveRawListings(&manifest); err != nil {
		return orchestration.Validated{}, err
	}
	if needsObjectListings(&manifest) {
		client, err := newAPIClient("")
		if err != nil {
			return orchestration.Validated{}, err
		}
		if err := resolveObjectListings(&manifest, client); err != nil {
			return orchestration.Validated{}, err
		}
	}
	return orchestration.Normalize(manifest)
}

func readProjectSpec(in specInput) (orchestration.Validated, error) {
	validated, err := parseSpec(in.source)
	if err != nil {
		return validated, err
	}
	for _, w := range validated.Warnings {
		fmt.Fprintln(os.Stderr, "warning:", w)
	}
	if err := validated.Manifest.EveryTaskInAnImage(); err != nil {
		return validated, err
	}
	return validated, validated.Manifest.PlacementNamed()
}

func shortDigest(digest string) string {
	digest = strings.TrimPrefix(digest, "sha256:")
	if len(digest) > 12 {
		return digest[:12]
	}
	return digest
}

const immutableHint = "a task's content is immutable once declared: give the changed task a new name, or use 'kairo task rerun' to run the same declaration again"

const nameTakenHint = "a task's name is declared once across every project: give the task a name no project has declared (such as one ending -r2), or use 'kairo task rerun' to run the one declared again"

func projectApply(args []string) error {
	fs := newFlags("project apply")
	api := apiFlag(fs)
	asJSON := fs.Bool("json", false, "print the daemon's response")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) > 1 {
		return usageError("project apply takes one DIR or FILE (default: the current directory)")
	}
	arg := ""
	if len(positional) == 1 {
		arg = positional[0]
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	in, err := loadSpec(arg, func() (*apiClient, error) { return client, nil })
	if err != nil {
		return err
	}
	validated, err := readProjectSpec(in)
	if err != nil {
		return err
	}
	validated.Manifest.SpecFiles = in.files
	if err := snapshotSources(client, in.specPath, &validated.Manifest); err != nil {
		return err
	}
	if err := resolveImages(&validated.Manifest); err != nil {
		return err
	}
	payload, err := client.call(http.MethodPost, "/api/projects", validated.Manifest)
	if err != nil {
		if ae := (*apiError)(nil); errors.As(err, &ae) && ae.Status == http.StatusConflict && ae.Code == "orchestration_conflict" {
			return fmt.Errorf("%w\nhint: %s", err, immutableHint)
		}
		if ae := (*apiError)(nil); errors.As(err, &ae) && ae.Status == http.StatusConflict && ae.Code == "task_name_taken" {
			return fmt.Errorf("%w\nhint: %s", err, nameTakenHint)
		}
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var applied struct {
		Project    json.RawMessage   `json:"project"`
		SpecDigest string            `json:"spec_digest"`
		Idempotent bool              `json:"idempotent"`
		Created    *[]string         `json:"created"`
		Unchanged  int               `json:"unchanged"`
		Kept       []string          `json:"kept_as_declared"`
		Plans      []data.StreamPlan `json:"stream_plans"`
		Rebuilt    []string          `json:"rebuilt"`
		OnFailure  []string          `json:"on_failure_changed"`
		Warnings   []string          `json:"warnings"`
	}
	if err := json.Unmarshal(payload, &applied); err != nil {
		return fmt.Errorf("decode apply response: %w", err)
	}
	name := validated.Manifest.Project.Name
	var named string
	if json.Unmarshal(applied.Project, &named) == nil && named != "" {
		name = named
	}
	switch {
	case applied.Created == nil:
		if applied.Idempotent {
			fmt.Printf("applied %s: no changes (idempotent)\n", name)
		} else {
			fmt.Printf("applied %s: %d tasks in the spec, digest %s\n", name, len(validated.Manifest.Tasks), shortDigest(applied.SpecDigest))
		}
	case len(*applied.Created) == 0 && (applied.Idempotent || applied.Unchanged == len(validated.Manifest.Tasks)):
		fmt.Printf("applied %s: no changes (idempotent)\n", name)
	default:
		fmt.Printf("applied %s: %d new task(s), %d unchanged\n", name, len(*applied.Created), applied.Unchanged)
		for _, task := range *applied.Created {
			fmt.Printf("  + %s\n", task)
		}
	}
	if len(applied.Kept) > 0 {
		fmt.Printf("%d task(s) written the same as declared but expanded otherwise now (what the project declares for its tasks, such as its defaults, changed since) keep what they were declared with: %s\n", len(applied.Kept), strings.Join(applied.Kept, ", "))
	}
	for _, r := range applied.Rebuilt {
		fmt.Println("run again for rebuild_when: " + r)
	}
	for _, task := range applied.OnFailure {
		fmt.Println("what to do when it fails changed (continue_after_failure, on_failure), from its next failure on (a task that already ended failed goes on with kairo task rerun): " + task)
	}
	for _, w := range applied.Warnings {
		fmt.Fprintln(os.Stderr, "warning:", w)
	}
	fmt.Print(streamPlansText(applied.Plans))
	return nil
}

func projectStatusCommand(args []string) error {
	fs := newFlags("project status")
	api := apiFlag(fs)
	var tasks stringList
	fs.Var(&tasks, "task", "only this task (repeatable)")
	match := fs.String("match", "", "only tasks whose name starts with PREFIX")
	state := fs.String("state", "", "only tasks in these states (comma separated)")
	live := fs.Bool("live", false, "only pending and running tasks")
	since := fs.String("since", "", "only tasks updated since DURATION ago (e.g. 2h) or an RFC 3339 time")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("project status requires PROJECT")
	}
	q := projectQuery{tasks: tasks, match: *match, states: splitList(*state), live: *live}
	if q.since, err = sinceStamp(*since); err != nil {
		return err
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	return client.print(http.MethodGet, q.path(positional[0]), nil)
}

func splitList(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func streamPlansText(plans []data.StreamPlan) string {
	var b strings.Builder
	for _, p := range plans {
		fmt.Fprintf(&b, "stream %s, read by task %s for %d records:\n", p.Stream, p.Task, p.Records)
		w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', tabwriter.AlignRight)
		fmt.Fprintln(w, "  SOURCE\tSHARE\tREAD\tEPOCH\tEPOCHS\t")
		for _, s := range p.Sources {
			epoch, epochs := "?", "?"
			if s.EpochRecords > 0 {
				epoch, epochs = strconv.FormatInt(s.EpochRecords, 10), strconv.FormatFloat(s.Epochs, 'f', 2, 64)
			} else if s.Files > 0 {
				epoch = fmt.Sprintf("%d of %d files counted", s.Counted, s.Files)
			}
			fmt.Fprintf(w, "  %s\t%.1f%%\t%d\t%s\t%s\t\n", s.Source, s.Share*100, s.Read, epoch, epochs)
		}
		w.Flush()
		if p.Stages {
			if p.WeightBy == "output" {
				fmt.Fprintln(&b, "  (shares are of what the stages give; each record read is taken to give one: a stage giving fewer reads more)")
			} else {
				fmt.Fprintln(&b, "  (each record read is taken to give one: a stage giving fewer reads more of every source)")
			}
		}
	}
	return b.String()
}
