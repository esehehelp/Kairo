package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/selectors"
)

// What the planner and the orchestration ask of the data lifecycle
// (store/data) in their own terms: an execution's spec and the planner's
// candidates.

// selectorNodesTx are the nodes (by id) with an enabled executor that
// matches an executor selector naming no node.
func selectorNodesTx(ctx context.Context, q queryer, selector string) (map[string]bool, []string, error) {
	match := map[string]bool{}
	var nodes []string
	err := eachRow(ctx, q, `SELECT node_id,attributes_json FROM executors WHERE enabled ORDER BY node_id,id`, nil, func(rows *sql.Rows) error {
		var node, attributes string
		if err := rows.Scan(&node, &attributes); err != nil {
			return err
		}
		if !match[node] && selectors.Matches(selector, node, attributes) {
			match[node] = true
			nodes = append(nodes, node)
		}
		return nil
	})
	return match, nodes, err
}

// pinInputNodeTx plans an execution onto the node of the store it names
// (spec.Store), else, with inputs, onto the best node for them
// (data.InputsNodesTx) that has an executor its labels match, else onto the
// first node that has one (the inputs are brought there), unless its
// executor selector names a node itself: a node no executor of which the
// labels match would never take it (issue #17). With no such node anywhere
// it goes on the best node for its inputs, to wait there for an executor
// (no_executor) and say what its inputs wait for. A gang is not pinned: its
// ranks go on distinct nodes (rank 0 reads the inputs).
func pinInputNodeTx(ctx context.Context, q queryer, project string, spec *ExecutionSpec) error {
	if len(spec.Inputs) == 0 && spec.Store == "" || spec.Gang != nil {
		return nil
	}
	var selector map[string]any
	if err := json.Unmarshal(spec.ExecutorSelector, &selector); err != nil || selector == nil {
		return err
	}
	if node, _ := selector["node"].(string); node != "" {
		return nil
	}
	if spec.Store != "" {
		declared, err := data.DeclaredStores(ctx, q)
		if err != nil {
			return err
		}
		for _, d := range declared {
			if d.ID == spec.Store {
				if d.Class != machine.StoreVolatile {
					return nil // its launch is refused, saying why
				}
				selector["node"] = d.Node
				body, err := json.Marshal(selector)
				if err != nil {
					return err
				}
				spec.ExecutorSelector = body
				return nil
			}
		}
		return nil // not declared: its launch is refused, saying why
	}
	var projectScopeID string
	if err := q.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, project).Scan(&projectScopeID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil // a project made by this very submission has no data yet
		}
		return err
	}
	declared, err := data.DeclaredStores(ctx, q)
	if err != nil {
		return err
	}
	best, err := data.InputsNodesTx(ctx, q, declared, projectScopeID, spec.Inputs)
	if err != nil || len(best) == 0 {
		return err
	}
	match, matching, err := selectorNodesTx(ctx, q, string(spec.ExecutorSelector))
	if err != nil {
		return err
	}
	node := best[0]
	if len(matching) > 0 {
		node = matching[0]
		for _, n := range best {
			if match[n] {
				node = n
				break
			}
		}
	}
	selector["node"] = node
	body, err := json.Marshal(selector)
	if err != nil {
		return err
	}
	spec.ExecutorSelector = body
	spec.NodeFromInputs = true
	return nil
}

// loadInputsWaits notes, on each candidate with inputs (of ids), why it is
// not admitted yet for them (data.InputsWaitTx). A gang's inputs are its rank
// 0's, which is not planned onto them: they are not waited for.
func loadInputsWaits(ctx context.Context, tx *sql.Tx, candidates []*planCandidate, ids []string) error {
	inputs := map[string]string{}
	fromInputs := map[string]bool{}
	replanned := map[string]time.Time{}
	err := eachRow(ctx, tx, `SELECT id,inputs_json,node_from_inputs,COALESCE(replanned_at,'') FROM execution_requests WHERE id=ANY($1::text[]) AND inputs_json IS NOT NULL`, []any{ids}, func(rows *sql.Rows) error {
		var id, body, at string
		var chosen bool
		if err := rows.Scan(&id, &body, &chosen, &at); err != nil {
			return err
		}
		inputs[id], fromInputs[id] = body, chosen
		replanned[id], _ = time.Parse(time.RFC3339Nano, at)
		return nil
	})
	if err != nil || len(inputs) == 0 {
		return err
	}
	declared, err := data.DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	for _, c := range candidates {
		body, ok := inputs[c.execution.ID]
		if !ok || c.gangID != "" {
			continue
		}
		if c.inputsWait, err = data.InputsWaitTx(ctx, tx, declared, c.execution.ProjectScopeID, c.selectorJSON, body); err != nil {
			return err
		}
		if fromInputs[c.execution.ID] {
			if c.inputCosts, c.nodeFromInputs, err = data.InputCostsTx(ctx, tx, declared, c.execution.ProjectScopeID, body); err != nil {
				return err
			}
			c.replannedAt = replanned[c.execution.ID]
		}
	}
	return nil
}

// loadStoreMoveWaits notes, on each candidate (of ids) naming a store being
// moved, that it waits for the move (store_moving).
func loadStoreMoveWaits(ctx context.Context, tx *sql.Tx, candidates []*planCandidate, ids []string) error {
	declared, err := data.DeclaredStores(ctx, tx)
	if err != nil {
		return err
	}
	moving := data.StoresBeingMoved(declared)
	if len(moving) == 0 {
		return nil
	}
	named := map[string]string{}
	err = eachRow(ctx, tx, `SELECT id,store_id FROM execution_requests WHERE id=ANY($1::text[]) AND store_id IS NOT NULL`, []any{ids}, func(rows *sql.Rows) error {
		var id, storeID string
		if err := rows.Scan(&id, &storeID); err != nil {
			return err
		}
		named[id] = storeID
		return nil
	})
	if err != nil {
		return err
	}
	for _, c := range candidates {
		if d, ok := moving[named[c.execution.ID]]; ok {
			c.storeWait = fmt.Sprintf("store %s is being moved from %s to %s", d.ID, d.MovedFrom, d.Root)
		}
	}
	return nil
}

// pinNodeSpec plans spec onto node (its executor selector's node).
func pinNodeSpec(spec *ExecutionSpec, node string) error {
	selector, err := selectors.PinNode(spec.ExecutorSelector, node)
	if err != nil {
		return err
	}
	spec.ExecutorSelector = selector
	return nil
}

// dataCallbacks is what the data lifecycle asks of the orchestration
// (data.Orchestration).
type dataCallbacks struct{}

func (dataCallbacks) EnsureProject(ctx context.Context, tx *sql.Tx, name string) (string, error) {
	scope, _, err := ensureScopeTx(ctx, tx, "project", nil, name)
	return scope.ID, err
}

func (dataCallbacks) RerunTask(ctx context.Context, tx *sql.Tx, taskScopeID, request, node string) (int, error) {
	ordinal, err := markTaskRerunTx(ctx, tx, taskScopeID, request, "kairo", nil, "")
	if err != nil {
		return 0, err
	}
	// planned onto node (rerunNodeTx)
	_, err = tx.ExecContext(ctx, `UPDATE orchestration_task_reruns SET node_id=$1 WHERE task_scope_id=$2 AND execution_ordinal=$3`, node, taskScopeID, ordinal)
	return ordinal, err
}
