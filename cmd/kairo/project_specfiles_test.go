package main

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"kairo/internal/api"
	"kairo/internal/pgtest"
	"kairo/internal/store"
)

// A project is applied from the files it is declared from only (issues #51,
// #52): a second spec file is refused; split writes kairo_project.toml and
// kairo_task.toml (the tasks that can still run) and declares the project
// from them instead; the spec file it was split from is then refused; another
// repository's kairo_task.toml names the project and is applied once added;
// prune may leave a kairo_task.toml with no task.
func TestAProjectIsAppliedFromItsFiles(t *testing.T) {
	isolateClientEnv(t)
	st, err := store.Open(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	_, token, err := st.CreateAPIToken(ctx, "operator", store.RoleAdmin, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("KAIRO_TOKEN", token)
	server := httptest.NewServer((&api.Server{Store: st}).Handler())
	defer server.Close()
	cli := func(args ...string) (string, error) {
		t.Helper()
		return captureStdout(t, func() error { return run(append(args, "--api", server.URL)) })
	}
	write := func(path, text string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	root := t.TempDir()
	repo, dict := filepath.Join(root, "repo"), filepath.Join(root, "dict")
	spec := filepath.Join(repo, "kairo.toml")
	write(spec, applySpec)
	if _, err := cli("project", "apply", spec); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(repo, "kairo-ctr.toml")
	write(other, applySpec)
	if _, err := cli("project", "apply", other); err == nil || !strings.Contains(err.Error(), "is declared from") || !strings.Contains(err.Error(), "kairo.toml") {
		t.Fatalf("a second spec file: %v", err)
	}
	if err := os.Remove(other); err != nil {
		t.Fatal(err)
	}

	// split: report, then write
	out, err := cli("project", "split", spec)
	if err != nil || !strings.Contains(out, "2 task(s) can still run") || !strings.Contains(out, "nothing changed") {
		t.Fatalf("split report: %v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(repo, "kairo_project.toml")); err == nil {
		t.Fatal("a report wrote files")
	}
	if out, err = cli("project", "split", spec, "--write"); err != nil {
		t.Fatalf("split: %v\n%s", err, out)
	}
	if _, err := os.Stat(spec); err == nil {
		t.Fatal("the spec file split stays")
	}
	projectText, _ := os.ReadFile(filepath.Join(repo, "kairo_project.toml"))
	taskText, _ := os.ReadFile(filepath.Join(repo, "kairo_task.toml"))
	if strings.Contains(string(projectText), "[[tasks]]") || strings.Count(string(taskText), "[[tasks]]") != 2 || !strings.Contains(string(projectText), "[images.py]") {
		t.Fatalf("split into\n%s\n---\n%s", projectText, taskText)
	}
	out, err = cli("project", "files", "p")
	if err != nil || !strings.Contains(out, "kairo_project.toml") || !strings.Contains(out, "kairo_task.toml") || strings.Contains(out, "kairo.toml\n") {
		t.Fatalf("files: %v\n%s", err, out)
	}
	if out, err = cli("project", "apply", repo); err != nil || !strings.Contains(out, "no changes") {
		t.Fatalf("apply the pair: %v %q", err, out)
	}
	write(spec, applySpec)
	if _, err := cli("project", "apply", spec); err == nil || !strings.Contains(err.Error(), "it was split") {
		t.Fatalf("the spec file it was split from: %v", err)
	}

	// another repository's tasks
	dictTasks := "project = \"p\"\n\n" + strings.Replace(applySpec[strings.Index(applySpec, "[[tasks]]"):strings.Index(applySpec, "[[tasks]]\nname = \"u\"")], `name = "t"`, `name = "dict-build"`, 1)
	write(filepath.Join(dict, "kairo_task.toml"), dictTasks)
	if _, err := cli("project", "apply", dict); err == nil || !strings.Contains(err.Error(), "is declared from") {
		t.Fatalf("a task file not added: %v", err)
	}
	if _, err := cli("project", "files", "p", "--add", filepath.Join(dict, "kairo_task.toml")); err != nil {
		t.Fatal(err)
	}
	if out, err = cli("project", "apply", dict); err != nil || !strings.Contains(out, "+ dict-build") {
		t.Fatalf("apply the other repository's tasks: %v %q", err, out)
	}

	// every task of the repository's file finished: pruned to none
	if _, err := st.CancelTask(ctx, "p", "dict-build", "operator", false); err != nil {
		t.Fatal(err)
	}
	if out, err = cli("project", "prune", dict, "--write"); err != nil || !strings.Contains(out, "dropped 1") {
		t.Fatalf("prune: %v\n%s", err, out)
	}
	pruned, _ := os.ReadFile(filepath.Join(dict, "kairo_task.toml"))
	if strings.Contains(string(pruned), "[[tasks]]") || !strings.Contains(string(pruned), `project = "p"`) {
		t.Fatalf("pruned to\n%s", pruned)
	}
	if out, err = cli("project", "apply", dict); err != nil {
		t.Fatalf("apply a task file with no task: %v %q", err, out)
	}
}

// Split in place keeps every table of the file but the tasks: [defaults]
// written after the last task, which a split would leave out with it, is
// refused rather than lost.
func TestSplitKeepsWhatFollowsTheTasks(t *testing.T) {
	text := []byte(applySpec + "[defaults]\nqueue = \"q\"\n")
	validated, err := parseSpec(text)
	if err != nil {
		t.Fatal(err)
	}
	result, err := pruneSpec(text, parseSpec, map[string]string{"t": "succeeded", "u": "succeeded"})
	if err != nil {
		t.Fatal(err)
	}
	head := []byte(strings.TrimRight(result.Head, "\r\n") + "\n")
	err = sameDeclaration(validated, text, result.Kept, head, []byte(result.Blocks), true, ".", ".")
	if err == nil || !strings.Contains(err.Error(), "defaults") {
		t.Fatalf("defaults after the tasks: %v", err)
	}
	if err := sameDeclaration(validated, []byte(applySpec), nil, head, nil, true, ".", "."); err != nil {
		t.Fatalf("a file with none: %v", err)
	}
}
