package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"kairo/internal/orchestration"
)

// specInput is a project's declaration as an apply reads it (issues #51,
// #52): from a directory's kairo_project.toml and kairo_task.toml, or from
// one spec file holding both.
type specInput struct {
	source   []byte // the declaration as one spec file would hold it
	specPath string // what relative source roots are resolved from
	taskPath string // the kairo_task.toml read, if any
	files    []orchestration.SpecFile
}

// specHost is the host an apply reads its files on.
func specHost() string {
	host, _ := os.Hostname()
	return host
}

// specFileAt is the file at path, as the daemon remembers it.
func specFileAt(path string) (orchestration.SpecFile, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return orchestration.SpecFile{}, err
	}
	return orchestration.SpecFile{Role: orchestration.SpecRoleOf(abs), Host: specHost(), Path: filepath.ToSlash(abs)}, nil
}

// loadSpec reads the declaration at arg: a directory (default: the current
// one) holding a kairo_project.toml and a kairo_task.toml (either may be
// named instead of the directory), or a spec file holding both. A
// kairo_task.toml with no kairo_project.toml beside it (another repository
// of the project) names its project, whose kairo_project.toml is read where
// the daemon says the project is declared from on this host.
func loadSpec(arg string, client func() (*apiClient, error)) (specInput, error) {
	if arg == "" {
		arg = "."
	}
	info, err := os.Stat(arg)
	if err != nil {
		return specInput{}, err
	}
	dir := arg
	if !info.IsDir() {
		if orchestration.SpecRoleOf(arg) == orchestration.SpecRoleSpec {
			source, err := os.ReadFile(arg)
			if err != nil {
				return specInput{}, err
			}
			file, err := specFileAt(arg)
			if err != nil {
				return specInput{}, err
			}
			return specInput{source: source, specPath: arg, files: []orchestration.SpecFile{file}}, nil
		}
		dir = filepath.Dir(arg)
	}
	projectPath := filepath.Join(dir, orchestration.ProjectFileName)
	taskPath := filepath.Join(dir, orchestration.TaskFileName)
	tasks, err := os.ReadFile(taskPath)
	hasTasks := err == nil
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return specInput{}, err
	}
	project, err := os.ReadFile(projectPath)
	switch {
	case err == nil:
	case errors.Is(err, fs.ErrNotExist) && hasTasks:
		name, err := orchestration.TaskFileProject(tasks)
		if err != nil {
			return specInput{}, err
		}
		if name == "" {
			return specInput{}, fmt.Errorf("%s has no %s beside it, and names no project: write project = \"NAME\" at its top", taskPath, orchestration.ProjectFileName)
		}
		if projectPath, err = projectFileOf(client, name); err != nil {
			return specInput{}, err
		}
		if project, err = os.ReadFile(projectPath); err != nil {
			return specInput{}, err
		}
	case errors.Is(err, fs.ErrNotExist):
		return specInput{}, fmt.Errorf("%s holds no %s nor %s", dir, orchestration.ProjectFileName, orchestration.TaskFileName)
	default:
		return specInput{}, err
	}
	var taskSource []byte
	if hasTasks {
		taskSource = tasks
	}
	source, err := orchestration.ComposeSpec(project, taskSource)
	if err != nil {
		return specInput{}, err
	}
	in := specInput{source: source, specPath: projectPath}
	for _, p := range []string{projectPath, taskPath} {
		if p == taskPath && !hasTasks {
			continue
		}
		file, err := specFileAt(p)
		if err != nil {
			return specInput{}, err
		}
		in.files = append(in.files, file)
	}
	if hasTasks {
		in.taskPath = taskPath
	}
	return in, nil
}

// projectFileOf is where project's kairo_project.toml is on this host, as the
// daemon remembers it.
func projectFileOf(client func() (*apiClient, error), project string) (string, error) {
	c, err := client()
	if err != nil {
		return "", err
	}
	files, err := projectSpecFiles(c, project)
	if err != nil {
		return "", err
	}
	host := specHost()
	for _, f := range files {
		if f.Role == orchestration.SpecRoleProject && strings.EqualFold(f.Host, host) {
			return filepath.FromSlash(f.Path), nil
		}
	}
	return "", fmt.Errorf("project %s is declared from no %s on this host (%s): kairo project files %s", project, orchestration.ProjectFileName, host, project)
}

// projectSpecFiles are the files project is declared from (none for a project
// the daemon does not know yet).
func projectSpecFiles(client *apiClient, project string) ([]orchestration.SpecFile, error) {
	status, body, err := client.do(http.MethodGet, "/api/projects/"+url.PathEscape(project)+"/files", nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNotFound {
		return nil, nil
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("project files: %w", httpError(status, body))
	}
	var parsed struct {
		Files []orchestration.SpecFile `json:"files"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("project files: %w", err)
	}
	return parsed.Files, nil
}

// specFilesChange is the body of POST /api/projects/{project}/files.
type specFilesChange struct {
	Add  []orchestration.SpecFile    `json:"add,omitempty"`
	Drop []orchestration.SpecFile    `json:"drop,omitempty"`
	Move [][2]orchestration.SpecFile `json:"move,omitempty"`
}

func printSpecFiles(files []orchestration.SpecFile) {
	sort.Slice(files, func(i, j int) bool { return files[i].String() < files[j].String() })
	fmt.Printf("%-8s %-16s %s\n", "ROLE", "HOST", "PATH")
	for _, f := range files {
		fmt.Printf("%-8s %-16s %s\n", f.Role, f.Host, f.Path)
	}
}

// projectFiles: kairo project files PROJECT [--add FILE]... [--drop FILE]...
// [--move OLD=NEW]... shows, or changes, the files the project is declared
// from (an apply from any other file is refused). FILEs are on this host.
func projectFiles(args []string) error {
	fs := newFlags("project files")
	api := apiFlag(fs)
	var add, drop, move stringList
	fs.Var(&add, "add", "declare the project from FILE too (another repository's kairo_task.toml)")
	fs.Var(&drop, "drop", "no longer declare the project from FILE")
	fs.Var(&move, "move", "OLD=NEW: the file at OLD is at NEW now")
	positional, err := parseFlags(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("project files requires PROJECT")
	}
	project := positional[0]
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	if len(add)+len(drop)+len(move) == 0 {
		files, err := projectSpecFiles(client, project)
		if err != nil {
			return err
		}
		if files == nil {
			return fmt.Errorf("project %s is declared from no file yet (its first apply remembers its files)", project)
		}
		printSpecFiles(files)
		return nil
	}
	var change specFilesChange
	for _, p := range add {
		file, err := specFileAt(p)
		if err != nil {
			return err
		}
		change.Add = append(change.Add, file)
	}
	for _, p := range drop {
		file, err := specFileAt(p)
		if err != nil {
			return err
		}
		change.Drop = append(change.Drop, file)
	}
	for _, m := range move {
		from, to, ok := strings.Cut(m, "=")
		if !ok {
			return usageError("--move takes OLD=NEW")
		}
		a, err := specFileAt(from)
		if err != nil {
			return err
		}
		b, err := specFileAt(to)
		if err != nil {
			return err
		}
		change.Move = append(change.Move, [2]orchestration.SpecFile{a, b})
	}
	var changed struct {
		Files []orchestration.SpecFile `json:"files"`
	}
	if err := client.callJSON(http.MethodPost, "/api/projects/"+url.PathEscape(project)+"/files", change, &changed); err != nil {
		return err
	}
	printSpecFiles(changed.Files)
	return nil
}
