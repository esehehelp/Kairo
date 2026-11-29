package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"kairo/internal/orchestration"
)

// projectSplit: kairo project split FILE [--write] splits a spec file
// holding both into its directory's kairo_project.toml and kairo_task.toml
// (issue #52). What comes before the first [[tasks]] block goes to the
// first, the tasks that can still run (as prune keeps them) to the second,
// both verbatim. The project is then declared from the two files instead
// of FILE, which is removed (the finished tasks stay declared in the
// daemon, and FILE in its repository's history).
//
// In a repository other than the one holding the project's
// kairo_project.toml, only a kairo_task.toml is written, naming the
// project, and only when FILE's tasks expand the same with that
// kairo_project.toml (what differs goes into it first).
func projectSplit(args []string) error {
	flags := newFlags("project split")
	api := apiFlag(flags)
	write := flags.Bool("write", false, "write the files and declare the project from them (default: only report)")
	positional, err := parseFlags(flags, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return usageError("project split requires the spec FILE to split")
	}
	path := positional[0]
	if orchestration.SpecRoleOf(path) != orchestration.SpecRoleSpec {
		return fmt.Errorf("%s is one of a split project's files already", path)
	}
	text, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	validated, err := orchestration.Parse(text)
	if err != nil {
		return err
	}
	project := validated.Manifest.Project.Name
	client, err := newAPIClient(*api)
	if err != nil {
		return err
	}
	states, err := projectTaskStates(client, project)
	if err != nil {
		return err
	}
	result, err := pruneSpec(text, orchestration.Parse, states)
	if err != nil {
		return err
	}
	known, err := projectSpecFiles(client, project)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	projectPath := filepath.Join(dir, orchestration.ProjectFileName)
	taskPath := filepath.Join(dir, orchestration.TaskFileName)
	mine, err := specFileAt(projectPath)
	if err != nil {
		return err
	}
	// the project's kairo_project.toml in another repository, if it has one
	elsewhere := ""
	for _, f := range known {
		if f.Role == orchestration.SpecRoleProject && strings.EqualFold(f.Host, specHost()) && orchestration.SpecPathKey(f.Path) != orchestration.SpecPathKey(mine.Path) {
			elsewhere = filepath.FromSlash(f.Path)
		}
	}
	var projectText, projectSource []byte
	taskText := []byte(result.Blocks)
	if elsewhere == "" {
		projectText = []byte(strings.TrimRight(result.Head, "\r\n") + "\n")
		projectSource = projectText
	} else {
		taskText = []byte(fmt.Sprintf("project = %q\n\n", project) + result.Blocks)
		if projectSource, err = os.ReadFile(elsewhere); err != nil {
			return err
		}
	}
	if err := sameDeclaration(validated, result.Kept, projectSource, taskText, dir, filepath.Dir(projectPathOr(elsewhere, projectPath))); err != nil {
		return fmt.Errorf("%s cannot be split as it is: %w", path, err)
	}

	fmt.Printf("%s: %d task(s) can still run or are depended on (kept), %d finished (left out: they stay declared in the daemon)\n", path, len(result.Kept), result.Dropped)
	if elsewhere == "" {
		fmt.Printf("  %s: the project (%d lines)\n", projectPath, strings.Count(string(projectText), "\n"))
	} else {
		fmt.Printf("  project %s's %s is %s\n", project, orchestration.ProjectFileName, elsewhere)
	}
	fmt.Printf("  %s: %d task(s)\n", taskPath, len(result.Kept))
	if !*write {
		fmt.Printf("nothing changed: run again with --write to write them, declare %s from them instead of %s, and remove %s\n", project, path, path)
		return nil
	}
	written := []string{taskPath}
	if elsewhere == "" {
		written = append([]string{projectPath}, written...)
	}
	for _, p := range written {
		if _, err := os.Lstat(p); err == nil {
			return fmt.Errorf("%s is there already: nothing written", p)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	undo := func() {
		for _, p := range written {
			_ = os.Remove(p)
		}
	}
	if elsewhere == "" {
		if err := os.WriteFile(projectPath, projectText, 0o644); err != nil {
			undo()
			return err
		}
	}
	if err := os.WriteFile(taskPath, taskText, 0o644); err != nil {
		undo()
		return err
	}
	// declared from the new files instead (a project the daemon does not
	// know yet is declared from them by its first apply)
	if known != nil {
		old, err := specFileAt(path)
		if err != nil {
			undo()
			return err
		}
		var files []orchestration.SpecFile
		for _, p := range written {
			f, err := specFileAt(p)
			if err != nil {
				undo()
				return err
			}
			files = append(files, f)
		}
		var change specFilesChange
		registered := false
		for _, f := range known {
			registered = registered || strings.EqualFold(f.Host, old.Host) && orchestration.SpecPathKey(f.Path) == orchestration.SpecPathKey(old.Path)
		}
		if registered {
			change.Move = [][2]orchestration.SpecFile{{old, files[0]}}
			change.Add = files[1:]
		} else {
			change.Add = files
		}
		var changed struct {
			Files []orchestration.SpecFile `json:"files"`
		}
		if err := client.callJSON(http.MethodPost, "/api/projects/"+url.PathEscape(project)+"/files", change, &changed); err != nil {
			undo()
			return err
		}
		printSpecFiles(changed.Files)
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("wrote %s, but %s stays: %w", strings.Join(written, " and "), path, err)
	}
	fmt.Printf("wrote %s; removed %s\n", strings.Join(written, " and "), path)
	return nil
}

func projectPathOr(elsewhere, here string) string {
	if elsewhere != "" {
		return elsewhere
	}
	return here
}

// sameDeclaration checks that a kairo_project.toml (projectSource, in
// projectDir) and kairo_task.toml (taskText) declare what the spec file of
// validated (in specDir) does, but for the tasks left out: each kept task
// with the same digest, and each source, image, raw and stream of the file
// the same (a source's root where it resolves to).
func sameDeclaration(validated orchestration.Validated, kept []string, projectSource, taskText []byte, specDir, projectDir string) error {
	composed, err := orchestration.ComposeSpec(projectSource, taskText)
	if err != nil {
		return err
	}
	pair, err := orchestration.Parse(composed)
	if err != nil {
		return err
	}
	var differ []string
	for _, name := range kept {
		if pair.TaskDigests[name] != validated.TaskDigests[name] {
			differ = append(differ, "task "+name)
		}
	}
	root := func(dir, r string) string {
		if r == "" {
			r = "."
		}
		if !filepath.IsAbs(r) {
			r = filepath.Join(dir, r)
		}
		abs, _ := filepath.Abs(r)
		return orchestration.SpecPathKey(filepath.ToSlash(abs))
	}
	for name, s := range validated.Manifest.Sources {
		p, ok := pair.Manifest.Sources[name]
		if !ok || root(specDir, s.Root) != root(projectDir, p.Root) || !reflect.DeepEqual(s.Paths, p.Paths) || !reflect.DeepEqual(s.Exclude, p.Exclude) {
			differ = append(differ, "sources."+name)
		}
	}
	for name, v := range validated.Manifest.Images {
		if p, ok := pair.Manifest.Images[name]; !ok || !reflect.DeepEqual(v, p) {
			differ = append(differ, "images."+name)
		}
	}
	for name, v := range validated.Manifest.Raws {
		if p, ok := pair.Manifest.Raws[name]; !ok || !reflect.DeepEqual(v, p) {
			differ = append(differ, "raws."+name)
		}
	}
	for name, v := range validated.Manifest.Streams {
		if p, ok := pair.Manifest.Streams[name]; !ok || !reflect.DeepEqual(v, p) {
			differ = append(differ, "streams."+name)
		}
	}
	if len(differ) > 0 {
		return fmt.Errorf("the split files would declare these otherwise: %s", strings.Join(differ, ", "))
	}
	return nil
}
