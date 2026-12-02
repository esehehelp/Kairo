package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"

	"kairo/internal/orchestration"
)

// projectValidate: kairo project validate FILE [--json].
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
	// the daemon only for a kairo_task.toml of another repository (where its
	// project's kairo_project.toml is)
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

// parseSpec parses a declaration as apply does: the files of each Hugging
// Face raw listed at its commit before it is normalized.
func parseSpec(source []byte) (orchestration.Validated, error) {
	manifest, err := orchestration.Decode(source)
	if err != nil {
		return orchestration.Validated{}, err
	}
	// the files of each Hugging Face raw at its commit (raw_listing.go)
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

// readProjectSpec is the declaration an apply sends: parsed (parseSpec), and
// every task in an image, as the daemon refuses it, before anything is
// staged.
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

// shortDigest is the first 12 hex digits of a digest.
func shortDigest(digest string) string {
	digest = strings.TrimPrefix(digest, "sha256:")
	if len(digest) > 12 {
		return digest[:12]
	}
	return digest
}

const immutableHint = "a task's content is immutable once declared: give the changed task a new name, or use 'kairo task rerun' to run the same declaration again"

// projectApply: kairo project apply FILE [--json].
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
	// the files it is declared from, which the daemon checks (issue #51)
	validated.Manifest.SpecFiles = in.files
	// the code each task runs in, as it is now (source_commands.go)
	if err := snapshotSources(client, in.specPath, &validated.Manifest); err != nil {
		return err
	}
	// the image each task runs in, by the digest its reference names now
	// (image_commands.go)
	if err := resolveImages(&validated.Manifest); err != nil {
		return err
	}
	payload, err := client.call(http.MethodPost, "/api/projects", validated.Manifest)
	if err != nil {
		if ae := (*apiError)(nil); errors.As(err, &ae) && ae.Status == http.StatusConflict && ae.Code == "orchestration_conflict" {
			return fmt.Errorf("%w\nhint: %s", err, immutableHint)
		}
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(payload)
		return err
	}
	var applied struct {
		Project    json.RawMessage `json:"project"`
		SpecDigest string          `json:"spec_digest"`
		Idempotent bool            `json:"idempotent"`
		Created    *[]string       `json:"created"`
		Unchanged  int             `json:"unchanged"`
		Kept       []string        `json:"kept_as_declared"`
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
		// A daemon older than the summary fields.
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
	return nil
}

// projectStatusCommand: kairo project status PROJECT [filters] prints the
// daemon's JSON as it is (scripts read it).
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
