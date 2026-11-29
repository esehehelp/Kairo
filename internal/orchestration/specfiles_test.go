package orchestration

import (
	"strings"
	"testing"
)

// A kairo_project.toml and a kairo_task.toml make the declaration one spec
// file would hold, with the same digests; each holds only what is its own,
// and a task file naming a project names the project file's. A task's
// written digest does not change with the defaults, its digest does.
func TestTheFilesOfASplitProjectComposeItsDeclaration(t *testing.T) {
	project := `schema_version = 1
[project]
name = "p"
[defaults]
queue = "q"
policy = "RunToCompletion@v1"
[defaults.execution]
schema_version = 2
argv = ["run"]
cwd = "/work"
`
	tasks := "[[tasks]]\nname = \"a\"\n"
	whole, err := Parse([]byte(project + tasks))
	if err != nil {
		t.Fatal(err)
	}
	composed, err := ComposeSpec([]byte(project), []byte("project = \"p\"\n"+tasks))
	if err != nil {
		t.Fatal(err)
	}
	pair, err := Parse(composed)
	if err != nil {
		t.Fatal(err)
	}
	if pair.Digest != whole.Digest || pair.TaskDigests["a"] != whole.TaskDigests["a"] || pair.Manifest.DeclaredDigests["a"] != whole.Manifest.DeclaredDigests["a"] {
		t.Fatal("the pair declares otherwise than the one file")
	}
	empty, err := ComposeSpec([]byte(project), nil)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := Parse(empty); err != nil || len(v.Manifest.Tasks) != 0 {
		t.Fatalf("no task file: %v %v", v.Manifest.Tasks, err)
	}
	for _, c := range []struct{ project, tasks, want string }{
		{project + tasks, "", "declares no tasks"},
		{project, "[images.py]\nref = \"x\"\n" + tasks, "images belong in kairo_project.toml"},
		{project, "project = \"q\"\n" + tasks, `names project "q"`},
		{project, "project = 3\n" + tasks, "project must be the project's name"},
	} {
		var taskSource []byte
		if c.tasks != "" {
			taskSource = []byte(c.tasks)
		}
		if _, err := ComposeSpec([]byte(c.project), taskSource); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q: %v", c.want, err)
		}
	}
	changed, err := Parse([]byte(strings.Replace(project, `argv = ["run"]`, `argv = ["run2"]`, 1) + tasks))
	if err != nil {
		t.Fatal(err)
	}
	if changed.TaskDigests["a"] == whole.TaskDigests["a"] || changed.Manifest.DeclaredDigests["a"] != whole.Manifest.DeclaredDigests["a"] {
		t.Fatal("a change of the defaults is a change of what the task was written as, or of nothing")
	}
	for path, role := range map[string]string{"D:/x/kairo_project.toml": SpecRoleProject, `D:\x\KAIRO_TASK.toml`: SpecRoleTask, "/x/kairo.toml": SpecRoleSpec} {
		if got := SpecRoleOf(path); got != role {
			t.Errorf("%s: %s", path, got)
		}
	}
	if SpecPathKey(`D:\Dev\X\kairo.toml`) != SpecPathKey("d:/dev/x/kairo.toml") || SpecPathKey("/srv/X") == SpecPathKey("/srv/x") || SpecPathKey(`/repo/a\b.toml`) == SpecPathKey("/repo/a/b.toml") {
		t.Error("path keys")
	}
	for path, absolute := range map[string]bool{"D:/x/kairo.toml": true, `d:\x`: true, "/srv/x": true, "x/kairo.toml": false, "D:x": false, "": false} {
		if SpecPathAbsolute(path) != absolute {
			t.Errorf("%q absolute: %v", path, !absolute)
		}
	}
}
