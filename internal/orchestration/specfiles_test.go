package orchestration

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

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

func TestPortsOfATask(t *testing.T) {
	base := "schema_version = 1\n[project]\nname = \"p\"\n[[tasks]]\nname = \"svc\"\nqueue = \"q\"\npolicy = \"RunToCompletion@v1\"\ndepends_on = []\n[tasks.execution]\nschema_version = 2\nargv = [\"serve\"]\ncwd = \"/w\"\n"
	v, err := Parse([]byte(base + "[[tasks.execution.ports]]\ncontainer = 8080\n[[tasks.execution.ports]]\ncontainer = 9000\nhost = 8180\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := v.Manifest.Tasks[0].Execution.Ports; len(got) != 2 || !reflect.DeepEqual(got[0], Port{Container: 8080, Host: 8080}) || !reflect.DeepEqual(got[1], Port{Container: 9000, Host: 8180}) {
		t.Fatalf("ports %+v", got)
	}
	allowed, err := Parse([]byte(base + "[[tasks.execution.ports]]\ncontainer = 8080\nallow = [\"task:kairo-inference/router-*\", \"project:ja2en-conv\", \"project:ja2en-conv\"]\n"))
	if err != nil || !reflect.DeepEqual(allowed.Manifest.Tasks[0].Execution.Ports[0].Allow, []string{"project:ja2en-conv", "task:kairo-inference/router-*"}) {
		t.Fatalf("a port's allow: %+v %v", allowed, err)
	}
	for _, bad := range []string{"[[tasks.execution.ports]]\ncontainer = 0\n", "[[tasks.execution.ports]]\ncontainer = 80\nhost = 70000\n", "[[tasks.execution.ports]]\ncontainer = 80\n[[tasks.execution.ports]]\ncontainer = 81\nhost = 80\n",
		"[[tasks.execution.ports]]\ncontainer = 80\nallow = [\"everyone\"]\n", "[[tasks.execution.ports]]\ncontainer = 80\nallow = [\"task:p\"]\n", "[[tasks.execution.ports]]\ncontainer = 80\nallow = [\"task:p/[\"]\n"} {
		if _, err := Parse([]byte(base + bad)); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	none, err := Parse([]byte(base))
	if err != nil {
		t.Fatal(err)
	}
	if body, _ := json.Marshal(none.Manifest.Tasks[0]); strings.Contains(string(body), "ports") {
		t.Fatalf("a task with no ports names them: %s", body)
	}
}

func TestTheDNSATaskDeclaresNamesAPortItPublishes(t *testing.T) {
	base := "schema_version = 1\n[project]\nname = \"p\"\n[[tasks]]\nname = \"svc\"\nqueue = \"q\"\npolicy = \"Persistent@v1\"\ndepends_on = []\n[tasks.execution]\nschema_version = 2\nargv = [\"serve\"]\ncwd = \"/w\"\n"
	port := "[[tasks.execution.ports]]\ncontainer = 8080\n"
	named, err := Parse([]byte(base + "dns = \"qwen4-35b-a3b\"\n" + port))
	if err != nil {
		t.Fatal(err)
	}
	if got := named.Manifest.Tasks[0].Execution.DNS; got != "qwen4-35b-a3b" {
		t.Fatalf("dns %q", got)
	}
	unnamed, err := Parse([]byte(base + port))
	if err != nil {
		t.Fatal(err)
	}
	if named.TaskDigests["svc"] == unnamed.TaskDigests["svc"] {
		t.Fatal("the dns is not part of the task's declaration")
	}
	if body, _ := json.Marshal(unnamed.Manifest.Tasks[0]); strings.Contains(string(body), "dns") {
		t.Fatalf("a task with no dns names one: %s", body)
	}
	for _, label := range []string{"Foo_bar", strings.Repeat("a", 64), " a", "-a", "a-", "a.b"} {
		if _, err := Parse([]byte(base + "dns = \"" + label + "\"\n" + port)); err == nil || !strings.Contains(err.Error(), "dns") {
			t.Errorf("%q: %v", label, err)
		}
	}
	if _, err := Parse([]byte(base + "dns = \"" + strings.Repeat("a", 63) + "\"\n" + port)); err != nil {
		t.Errorf("63 characters: %v", err)
	}
	if _, err := Parse([]byte(base + "dns = \"svc\"\n")); err == nil || !strings.Contains(err.Error(), "ports") {
		t.Errorf("without ports: %v", err)
	}
}

func TestADNSIsRefusedInAProjectWhoseNameIsNoDNSLabel(t *testing.T) {
	task := "[[tasks]]\nname = \"svc\"\nqueue = \"q\"\npolicy = \"Persistent@v1\"\ndepends_on = []\n[tasks.execution]\nschema_version = 2\nargv = [\"serve\"]\ncwd = \"/w\"\n"
	port := "[[tasks.execution.ports]]\ncontainer = 8080\n"
	for _, project := range []string{"Lab", "neo-ime-surfread-v1.1", "under_score"} {
		body := "schema_version = 1\n[project]\nname = \"" + project + "\"\n" + task
		if _, err := Parse([]byte(body + "dns = \"chat\"\n" + port)); err == nil || !strings.Contains(err.Error(), "dns") || !strings.Contains(err.Error(), project) {
			t.Errorf("%s: %v", project, err)
		}
		if _, err := Parse([]byte(body + port)); err != nil {
			t.Errorf("%s without a dns: %v", project, err)
		}
	}
	if _, err := Parse([]byte("schema_version = 1\n[project]\nname = \"lab\"\n" + task + "dns = \"chat\"\n" + port)); err != nil {
		t.Errorf("lab: %v", err)
	}
}

func TestSecretsOfATask(t *testing.T) {
	base := "schema_version = 1\n[project]\nname = \"p\"\n[[tasks]]\nname = \"svc\"\nqueue = \"q\"\npolicy = \"RunToCompletion@v1\"\ndepends_on = []\n[tasks.execution]\nschema_version = 2\nargv = [\"serve\"]\ncwd = \"/w\"\n"
	v, err := Parse([]byte(base + "secrets = [\"zeta\", \"alpha\", \"zeta\"]\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := v.Manifest.Tasks[0].Execution.Secrets; len(got) != 2 || got[0] != "alpha" || got[1] != "zeta" {
		t.Fatalf("secrets %v", got)
	}
	if _, err := Parse([]byte(base + "secrets = [\"../etc\"]\n")); err == nil {
		t.Fatal("a bad secret name accepted")
	}
	none, err := Parse([]byte(base))
	if err != nil {
		t.Fatal(err)
	}
	if body, _ := json.Marshal(none.Manifest.Tasks[0]); strings.Contains(string(body), "secrets") {
		t.Fatalf("a task with no secrets names them: %s", body)
	}
}
