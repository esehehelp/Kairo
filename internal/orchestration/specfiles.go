package orchestration

import (
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

// A project is declared from files Kairo remembers (issues #51, #52): its
// kairo_project.toml (the project and what it runs in: [project], [sources],
// [images], [raws], [streams], [defaults]) and a kairo_task.toml ([[tasks]]
// only) beside it or in another repository of the project; or, until it is
// split, one spec file holding both.
const (
	ProjectFileName = "kairo_project.toml"
	TaskFileName    = "kairo_task.toml"
)

// The roles of a spec file.
const (
	SpecRoleProject = "project" // a kairo_project.toml
	SpecRoleTask    = "task"    // a kairo_task.toml
	SpecRoleSpec    = "spec"    // one file holding both (any other name)
)

// SpecFile is a file a project is declared from, where an apply read it: the
// host and the file's absolute path there.
type SpecFile struct {
	Role string `json:"role"`
	Host string `json:"host"`
	Path string `json:"path"`
}

// SpecRoleOf is the role of a file by its name.
func SpecRoleOf(file string) string {
	switch strings.ToLower(path.Base(strings.ReplaceAll(file, `\`, "/"))) {
	case ProjectFileName:
		return SpecRoleProject
	case TaskFileName:
		return SpecRoleTask
	}
	return SpecRoleSpec
}

// SpecPathKey is what two spellings of one file's path share: on a Windows
// drive (C:/... or C:\...) forward slashes and no case; a POSIX path as it
// is (a backslash is a character of a name there).
func SpecPathKey(file string) string {
	if windowsPath(file) {
		return strings.ToLower(strings.ReplaceAll(file, `\`, "/"))
	}
	return file
}

func windowsPath(file string) bool {
	return len(file) >= 3 && file[1] == ':' && (file[2] == '/' || file[2] == '\\') && (file[0]|0x20 >= 'a' && file[0]|0x20 <= 'z')
}

// SpecPathAbsolute reports whether file is an absolute path: of a Windows
// drive, or a POSIX one.
func SpecPathAbsolute(file string) bool {
	return windowsPath(file) || strings.HasPrefix(file, "/")
}

// String is the file as people name it: host:path.
func (f SpecFile) String() string { return f.Host + ":" + f.Path }

// TaskFileProject is the project a kairo_task.toml names (project = "NAME"),
// "" when it names none (it is the project's beside its kairo_project.toml).
func TaskFileProject(source []byte) (string, error) {
	raw, err := decodeTaskFile(source)
	if err != nil {
		return "", err
	}
	name, _ := raw["project"].(string)
	return strings.TrimSpace(name), nil
}

func decodeTaskFile(source []byte) (map[string]any, error) {
	var raw map[string]any
	if _, err := toml.Decode(string(source), &raw); err != nil {
		return nil, fmt.Errorf("%s: parse TOML: %w", TaskFileName, err)
	}
	var other []string
	for key, value := range raw {
		switch key {
		case "tasks":
		case "project":
			if _, ok := value.(string); !ok {
				return nil, fmt.Errorf("%s: project must be the project's name (project = \"NAME\")", TaskFileName)
			}
		default:
			other = append(other, key)
		}
	}
	if len(other) > 0 {
		sort.Strings(other)
		return nil, fmt.Errorf("%s holds only [[tasks]] (and project = \"NAME\" in a repository other than the kairo_project.toml's): %s belong in %s", TaskFileName, strings.Join(other, ", "), ProjectFileName)
	}
	return raw, nil
}

// ComposeSpec is the declaration a kairo_project.toml and a kairo_task.toml
// make together, as one spec file would hold it (tasks may be nil: no task
// file, or an empty one). A task file naming a project names the project
// file's.
func ComposeSpec(project, tasks []byte) ([]byte, error) {
	var raw map[string]any
	if _, err := toml.Decode(string(project), &raw); err != nil {
		return nil, fmt.Errorf("%s: parse TOML: %w", ProjectFileName, err)
	}
	if _, ok := raw["tasks"]; ok {
		return nil, fmt.Errorf("%s declares no tasks: they go in %s", ProjectFileName, TaskFileName)
	}
	if tasks != nil {
		taskRaw, err := decodeTaskFile(tasks)
		if err != nil {
			return nil, err
		}
		if named, _ := taskRaw["project"].(string); strings.TrimSpace(named) != "" {
			table, _ := raw["project"].(map[string]any)
			if own, _ := table["name"].(string); strings.TrimSpace(own) != strings.TrimSpace(named) {
				return nil, fmt.Errorf("%s names project %q, but the %s is project %q's", TaskFileName, named, ProjectFileName, own)
			}
		}
		if list, ok := taskRaw["tasks"]; ok {
			raw["tasks"] = list
		}
	}
	var out strings.Builder
	if err := toml.NewEncoder(&out).Encode(raw); err != nil {
		return nil, errors.New("compose the project's declaration: " + err.Error())
	}
	return []byte(out.String()), nil
}
