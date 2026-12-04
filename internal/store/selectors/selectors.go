package selectors

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const ContainerRuntimeAttribute = "runtime"

func Matches(selectorJSON, nodeID, executorJSON string) bool {
	var selector struct {
		Labels    map[string]string `json:"labels"`
		Node      string            `json:"node"`
		Container bool              `json:"container"`
		Secrets   []string          `json:"secrets"`
	}
	var attributes map[string]any
	if json.Unmarshal([]byte(selectorJSON), &selector) != nil || json.Unmarshal([]byte(executorJSON), &attributes) != nil {
		return false
	}
	if selector.Node != "" && selector.Node != nodeID {
		return false
	}
	runtime, _ := attributes[ContainerRuntimeAttribute].(string)
	if selector.Container != (runtime != "") {
		return false
	}
	for key, want := range selector.Labels {
		if fmt.Sprint(attributes[key]) != want {
			return false
		}
	}
	held, _ := attributes[SecretsAttribute].(string)
	for _, name := range selector.Secrets {
		if !slices.Contains(strings.Split(held, ","), name) {
			return false
		}
	}
	return true
}

const SecretsAttribute = "secrets"

var secretName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

func ValidSecretName(name string) bool { return secretName.MatchString(name) }

func Secrets(selector json.RawMessage) []string {
	var sel struct {
		Secrets []string `json:"secrets"`
	}
	_ = json.Unmarshal(selector, &sel)
	return sel.Secrets
}

func NormalizeSecrets(names []string) ([]string, error) {
	var out []string
	for _, name := range names {
		name = strings.TrimSpace(name)
		if !ValidSecretName(name) {
			return nil, fmt.Errorf("secret %q: lowercase letters, digits, '.', '_' or '-', a letter or digit first, at most 63", name)
		}
		if !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out, nil
}

func Container(selector string) bool {
	var sel struct {
		Container bool `json:"container"`
	}
	_ = json.Unmarshal([]byte(selector), &sel)
	return sel.Container
}

func Node(selector string) string {
	var sel struct {
		Node string `json:"node"`
	}
	_ = json.Unmarshal([]byte(selector), &sel)
	return sel.Node
}

func PinNode(selector json.RawMessage, node string) (json.RawMessage, error) {
	var fields map[string]any
	if err := json.Unmarshal(selector, &fields); err != nil || fields == nil {
		return nil, fmt.Errorf("executor selector: %v", err)
	}
	fields["node"] = node
	return json.Marshal(fields)
}
