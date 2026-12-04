package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"kairo/internal/orchestration"
)

func specFile(path string) orchestration.SpecFile {
	return orchestration.SpecFile{Role: orchestration.SpecRoleOf(path), Host: "operator-pc", Path: path}
}

func fromFiles(t *testing.T, source string, files ...string) orchestration.Validated {
	t.Helper()
	spec := projectSpec(t, source)
	for _, f := range files {
		spec.Manifest.SpecFiles = append(spec.Manifest.SpecFiles, specFile(f))
	}
	return spec
}

func TestAProjectIsDeclaredFromItsFilesOnly(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	first := crossFileManifest("\n[[tasks]]\nname = \"control\"\n")
	if _, err := store.ApplyProject(ctx, fromFiles(t, first, "D:/Dev/exp/kairo.toml")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, fromFiles(t, first, `d:\dev\EXP\kairo.toml`)); err != nil {
		t.Fatalf("the same file spelled otherwise: %v", err)
	}
	second := crossFileManifest("\n[[tasks]]\nname = \"judge\"\n")
	_, err := store.ApplyProject(ctx, fromFiles(t, second, "D:/Dev/exp/kairo-ctr.toml"))
	if !errors.Is(err, ErrSpecFileRefused) || !strings.Contains(err.Error(), "operator-pc:D:/Dev/exp/kairo.toml") {
		t.Fatalf("a second spec file: %v", err)
	}
	if _, err := store.ApplyProject(ctx, projectSpec(t, second)); err != nil {
		t.Fatalf("an apply naming no file (the daemon's own): %v", err)
	}

	files, err := store.ChangeProjectSpecFiles(ctx, "experiments", SpecFilesChange{
		Move: [][2]orchestration.SpecFile{{specFile("D:/Dev/exp/kairo.toml"), specFile("D:/Dev/exp/kairo_project.toml")}},
		Add:  []orchestration.SpecFile{specFile("D:/Dev/exp/kairo_task.toml")},
	})
	if err != nil || len(files) != 2 {
		t.Fatalf("split %+v %v", files, err)
	}
	pair := []string{"D:/Dev/exp/kairo_project.toml", "D:/Dev/exp/kairo_task.toml"}
	if _, err := store.ApplyProject(ctx, fromFiles(t, first, pair...)); err != nil {
		t.Fatalf("the pair: %v", err)
	}
	_, err = store.ApplyProject(ctx, fromFiles(t, first, "D:/Dev/exp/kairo.toml"))
	if !errors.Is(err, ErrSpecFileRefused) || !strings.Contains(err.Error(), "it was split") {
		t.Fatalf("the spec file it was split from: %v", err)
	}
	if _, err := store.ChangeProjectSpecFiles(ctx, "experiments", SpecFilesChange{Add: []orchestration.SpecFile{specFile("D:/Dev/exp/kairo.toml")}}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.ApplyProject(ctx, fromFiles(t, first, "D:/Dev/exp/kairo.toml")); !errors.Is(err, ErrSpecFileRefused) {
		t.Fatalf("a registered spec file of a split project: %v", err)
	}
	if _, err := store.ChangeProjectSpecFiles(ctx, "experiments", SpecFilesChange{Drop: []orchestration.SpecFile{specFile("D:/Dev/exp/kairo.toml")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ChangeProjectSpecFiles(ctx, "experiments", SpecFilesChange{Add: []orchestration.SpecFile{specFile("exp/kairo_task.toml")}}); !errors.Is(err, ErrSpecFileRefused) {
		t.Fatalf("a relative path: %v", err)
	}

	other := []string{"D:/Dev/exp/kairo_project.toml", "D:/Dev/exp-dict/kairo_task.toml"}
	if _, err := store.ApplyProject(ctx, fromFiles(t, first, other...)); !errors.Is(err, ErrSpecFileRefused) {
		t.Fatalf("a task file not added: %v", err)
	}
	if _, err := store.ChangeProjectSpecFiles(ctx, "experiments", SpecFilesChange{Add: []orchestration.SpecFile{specFile("D:/Dev/exp-dict/kairo_task.toml")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyProject(ctx, fromFiles(t, first, other...)); err != nil {
		t.Fatalf("a task file added: %v", err)
	}
	if _, err := store.ChangeProjectSpecFiles(ctx, "experiments", SpecFilesChange{Add: []orchestration.SpecFile{specFile("D:/Dev/exp-dict/kairo_project.toml")}}); !errors.Is(err, ErrSpecFileRefused) {
		t.Fatalf("a second project file: %v", err)
	}
	if _, err := store.ChangeProjectSpecFiles(ctx, "experiments", SpecFilesChange{Drop: []orchestration.SpecFile{specFile("D:/Dev/nowhere/kairo_task.toml")}}); !errors.Is(err, ErrSpecFileRefused) {
		t.Fatalf("dropping a file it is not declared from: %v", err)
	}
	if got, err := store.ProjectSpecFiles(ctx, "experiments"); err != nil || len(got) != 3 {
		t.Fatalf("files %+v %v", got, err)
	}
	if _, err := store.ProjectSpecFiles(ctx, "nobody"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an unknown project: %v", err)
	}
	if _, err := store.ChangeProjectSpecFiles(ctx, "experiments", SpecFilesChange{Add: []orchestration.SpecFile{{Role: "task", Host: "operator-pc", Path: "D:/x/kairo.toml"}}}); !errors.Is(err, ErrSpecFileRefused) {
		t.Fatalf("a role its name does not have: %v", err)
	}
}

func TestATaskKeepsItsDeclarationWhenTheDefaultsChange(t *testing.T) {
	store := openCoordinationStore(t)
	ctx := context.Background()
	task := "\n[[tasks]]\nname = \"control\"\n"
	if _, err := store.ApplyProject(ctx, projectSpec(t, crossFileManifest(task))); err != nil {
		t.Fatal(err)
	}
	if _, err := store.testExec(`UPDATE orchestration_tasks SET declared_digest=NULL`); err != nil {
		t.Fatal(err)
	}
	applied, err := store.ApplyProject(ctx, projectSpec(t, crossFileManifest(task)))
	if err != nil || applied.Unchanged != 1 {
		t.Fatalf("again %+v %v", applied, err)
	}
	var declared string
	if err := store.db.QueryRowContext(ctx, `SELECT COALESCE(declared_digest,'') FROM orchestration_tasks WHERE name='control'`).Scan(&declared); err != nil || declared == "" {
		t.Fatalf("declared digest kept %q %v", declared, err)
	}
	changedDefaults := strings.Replace(crossFileManifest(task+"\n[[tasks]]\nname = \"judge\"\n"), `argv = ["python", "run.py"]`, `argv = ["python", "run2.py"]`, 1)
	applied, err = store.ApplyProject(ctx, projectSpec(t, changedDefaults))
	if err != nil || applied.Unchanged != 1 || len(applied.KeptDeclared) != 1 || applied.KeptDeclared[0] != "control" || len(applied.Created) != 1 {
		t.Fatalf("defaults changed %+v %v", applied, err)
	}
	var controlArgv, judgeArgv string
	if err := store.db.QueryRowContext(ctx, `SELECT execution_template_json FROM orchestration_tasks WHERE name='control'`).Scan(&controlArgv); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT execution_template_json FROM orchestration_tasks WHERE name='judge'`).Scan(&judgeArgv); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(controlArgv, `"run.py"`) || !strings.Contains(judgeArgv, `"run2.py"`) {
		t.Fatalf("control runs %s, judge %s", controlArgv, judgeArgv)
	}
	rewritten := crossFileManifest("\n[[tasks]]\nname = \"control\"\nqueue = \"other\"\n")
	if _, err := store.ApplyProject(ctx, projectSpec(t, rewritten)); !errors.Is(err, ErrOrchestrationConflict) {
		t.Fatalf("a task written otherwise: %v", err)
	}
}
