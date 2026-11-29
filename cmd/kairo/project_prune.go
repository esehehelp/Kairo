package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"

	"kairo/internal/orchestration"
)

var (
	taskBlockStart = regexp.MustCompile(`(?m)^\[\[tasks\]\][ \t]*\r?$`)
	taskBlockName  = regexp.MustCompile(`(?m)^name[ \t]*=[ \t]*"([^"]+)"`)
)

// pruneResult is what prune keeps of a spec file or a kairo_task.toml.
type pruneResult struct {
	Text    string   // head + the kept [[tasks]] blocks, verbatim
	Head    string   // what comes before the first [[tasks]] block, verbatim
	Blocks  string   // the kept [[tasks]] blocks, verbatim
	Kept    []string // sorted
	Live    []string // sorted
	Dropped int
}

// pruneSpec keeps the Tasks of text that can still run (a live state, or not declared yet) and every Task they
// depend on, transitively; the other Tasks' blocks are dropped. `apply` is additive, so a dropped Task is neither
// cancelled nor forgotten: its declaration and result stay in the daemon. Kept blocks are copied verbatim, so
// their digests do not change (checked by parsing the result). parse makes text the project's declaration: text
// itself for a spec file, text with its kairo_project.toml for a kairo_task.toml.
func pruneSpec(text []byte, parse func([]byte) (orchestration.Validated, error), states map[string]string) (pruneResult, error) {
	validated, err := parse(text)
	if err != nil {
		return pruneResult{}, err
	}
	tasks := map[string]orchestration.Task{}
	for _, t := range validated.Manifest.Tasks {
		tasks[t.Name] = t
	}
	source := string(text)
	starts := taskBlockStart.FindAllStringIndex(source, -1)
	if len(starts) != len(tasks) {
		return pruneResult{}, fmt.Errorf("found %d [[tasks]] headers for %d tasks; prune needs one header line per task", len(starts), len(tasks))
	}
	if len(starts) == 0 {
		return pruneResult{Text: source, Head: source}, nil
	}
	head := source[:starts[0][0]]
	blocks := map[string]string{}
	order := []string{}
	for i, s := range starts {
		end := len(source)
		if i+1 < len(starts) {
			end = starts[i+1][0]
		}
		block := source[s[0]:end]
		m := taskBlockName.FindStringSubmatch(block)
		if m == nil {
			return pruneResult{}, fmt.Errorf("[[tasks]] block %d has no name line", i+1)
		}
		if _, ok := tasks[m[1]]; !ok {
			return pruneResult{}, fmt.Errorf("block name %q is not a task of the spec", m[1])
		}
		blocks[m[1]] = block
		order = append(order, m[1])
	}
	keep := map[string]bool{}
	var live, todo []string
	for _, name := range order {
		state, declared := states[name]
		if !declared || liveState(state) {
			live = append(live, name)
			todo = append(todo, name)
		}
	}
	for len(todo) > 0 {
		name := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		if keep[name] {
			continue
		}
		keep[name] = true
		todo = append(todo, tasks[name].DependsOn...)
	}
	var kept []string
	var out strings.Builder
	for _, name := range order {
		if keep[name] {
			out.WriteString(blocks[name])
			kept = append(kept, name)
		}
	}
	sort.Strings(kept)
	sort.Strings(live)
	keptBlocks := strings.TrimRight(out.String(), "\r\n")
	if keptBlocks != "" {
		keptBlocks += "\n"
	}
	result := pruneResult{Text: strings.TrimRight(head+keptBlocks, "\r\n") + "\n", Head: head, Blocks: keptBlocks, Kept: kept, Live: live, Dropped: len(order) - len(kept)}
	pruned, err := parse([]byte(result.Text))
	if err != nil {
		return pruneResult{}, fmt.Errorf("pruned spec does not parse: %w", err)
	}
	for _, name := range kept {
		if pruned.TaskDigests[name] != validated.TaskDigests[name] {
			return pruneResult{}, fmt.Errorf("task %q changed its digest in the pruned spec", name)
		}
	}
	return result, nil
}

// pruneTarget is the file prune rewrites at arg, and how its text makes the project's declaration: a spec
// file holding both, or the kairo_task.toml of a project's directory (with its kairo_project.toml).
func pruneTarget(arg string, client *apiClient) (path string, parse func([]byte) (orchestration.Validated, error), err error) {
	in, err := loadSpec(arg, func() (*apiClient, error) { return client, nil })
	if err != nil {
		return "", nil, err
	}
	if len(in.files) == 1 && in.files[0].Role == orchestration.SpecRoleSpec {
		return in.specPath, orchestration.Parse, nil
	}
	if in.taskPath == "" {
		return "", nil, fmt.Errorf("no %s beside %s: nothing to prune", orchestration.TaskFileName, in.specPath)
	}
	project, err := os.ReadFile(in.specPath)
	if err != nil {
		return "", nil, err
	}
	return in.taskPath, func(text []byte) (orchestration.Validated, error) {
		source, err := orchestration.ComposeSpec(project, text)
		if err != nil {
			return orchestration.Validated{}, err
		}
		return orchestration.Parse(source)
	}, nil
}

// projectPrune: `kairo project prune [--api URL] [--write] [PATH]` asks the daemon for the project's task states
// and rewrites (with --write) the project's kairo_task.toml (PATH a directory, the current one by default), or a
// spec file holding both, to the Tasks that can still run and their dependencies. A kairo_task.toml may be left
// with no task.
func projectPrune(args []string) error {
	fs := newFlags("project prune")
	api := apiFlag(fs)
	write := fs.Bool("write", false, "rewrite the file (default: only report)")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) > 1 {
		return usageError("project prune takes one DIR or FILE (default: the current directory)")
	}
	arg := ""
	if len(positional) == 1 {
		arg = positional[0]
	}
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	path, parse, err := pruneTarget(arg, client)
	if err != nil {
		return err
	}
	text, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	validated, err := parse(text)
	if err != nil {
		return err
	}
	states, err := projectTaskStates(client, validated.Manifest.Project.Name)
	if err != nil {
		return err
	}
	result, err := pruneSpec(text, parse, states)
	if err != nil {
		return err
	}
	fmt.Printf("tasks in file %d, live %d, kept with dependencies %d, dropped %d\n",
		len(result.Kept)+result.Dropped, len(result.Live), len(result.Kept), result.Dropped)
	for _, name := range result.Kept {
		state, ok := states[name]
		if !ok {
			state = "undeclared"
		}
		fmt.Printf("  %-10s %s\n", state, name)
	}
	if !*write {
		return nil
	}
	if err := os.WriteFile(path, []byte(result.Text), 0o644); err != nil {
		return err
	}
	fmt.Printf("wrote %s\n", path)
	return nil
}

func projectTaskStates(client *apiClient, project string) (map[string]string, error) {
	status, body, err := client.do(http.MethodGet, "/api/projects/"+url.PathEscape(project), nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return map[string]string{}, nil // nothing applied yet: every task is undeclared
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("project status: %w", httpError(status, body))
	}
	var parsed struct {
		Project struct {
			Tasks []struct {
				Name  string `json:"name"`
				State string `json:"state"`
			} `json:"tasks"`
		} `json:"project"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("project status: %w", err)
	}
	states := map[string]string{}
	for _, t := range parsed.Project.Tasks {
		states[t.Name] = t.State
	}
	return states, nil
}
