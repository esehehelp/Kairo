// Package selectors is an execution's executor selector as its record keeps
// it (execution_requests.executor_selector_json): the labels an executor
// must have, the node it must be on when one is named, and whether it runs
// containers. The scheduler places executions with it (store), and the data
// lifecycle asks with it where a task can run again (store/data).
package selectors

import (
	"encoding/json"
	"fmt"
)

// ContainerRuntimeAttribute is the executor attribute naming the container
// runtime it runs attempts in ("incus"); an executor without it runs them
// on its host.
const ContainerRuntimeAttribute = "runtime"

// Matches reports whether an executor of node nodeID with the attributes
// executorJSON matches an executor selector: its labels, when it names one
// its node, and whether it runs containers (the selector's "container", set
// for an execution in an image: such an execution runs only on an executor
// with a container runtime, and nothing else does).
func Matches(selectorJSON, nodeID, executorJSON string) bool {
	var selector struct {
		Labels    map[string]string `json:"labels"`
		Node      string            `json:"node"`
		Container bool              `json:"container"`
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
	return true
}

// Node is the node an executor selector names ("" for none).
func Node(selector string) string {
	var sel struct {
		Node string `json:"node"`
	}
	_ = json.Unmarshal([]byte(selector), &sel)
	return sel.Node
}

// PinNode is selector naming node: what plans an execution onto it.
func PinNode(selector json.RawMessage, node string) (json.RawMessage, error) {
	var fields map[string]any
	if err := json.Unmarshal(selector, &fields); err != nil || fields == nil {
		return nil, fmt.Errorf("executor selector: %v", err)
	}
	fields["node"] = node
	return json.Marshal(fields)
}
