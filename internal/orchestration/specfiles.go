package orchestration

import (
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

const (
	ProjectFileName = "kairo_project.toml"
	TaskFileName    = "kairo_task.toml"
)

const (
	SpecRoleProject = "project"
	SpecRoleTask    = "task"
	SpecRoleSpec    = "spec"
)

type SpecFile struct {
	Role string `json:"role"`
	Host string `json:"host"`
	Path string `json:"path"`
}

func SpecRoleOf(file string) string {
	switch strings.ToLower(path.Base(strings.ReplaceAll(file, `\`, "/"))) {
	case ProjectFileName:
		return SpecRoleProject
	case TaskFileName:
		return SpecRoleTask
	}
	return SpecRoleSpec
}

func SpecPathKey(file string) string {
	if windowsPath(file) {
		return strings.ToLower(strings.ReplaceAll(file, `\`, "/"))
	}
	return file
}

func windowsPath(file string) bool {
	return len(file) >= 3 && file[1] == ':' && (file[2] == '/' || file[2] == '\\') && (file[0]|0x20 >= 'a' && file[0]|0x20 <= 'z')
}

func SpecPathAbsolute(file string) bool {
	return windowsPath(file) || strings.HasPrefix(file, "/")
}

func (f SpecFile) String() string { return f.Host + ":" + f.Path }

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
