package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

// Inputs (datainput) are what an execution reads, handed to its attempts by
// path as KAIRO_INPUT_<NAME>, never named by a path the task chose:
//   - a task input is the output of the latest run of a task of the same
//     project (the declaring task depends on it, so that run has succeeded
//     before this one is planned);
//   - a data input is the newest data object of the project with that name
//     (an imported directory, say); an object input is a data object by id.
//
// An input is read where it is on the node an attempt runs on: a run's
// output directory still on its volatile store, an imported directory still
// where it was imported from, or the object brought to that node
// (placements.go: fetched from its durable copy and unpacked under
// <root>/inputs/<object id>). An execution with inputs is planned onto a
// node (its executor selector naming none of its own): the one every input
// is on, else the one the first is on or was made on; it waits
// (inputs_not_ready) until each is there, those missing being brought there
// meanwhile, and once launched each is checked to be there, in its
// executor's namespace (a launch that finds one not there aborts saying
// why). While a task that is pending or running, or an execution not yet
// ended, names an input, the directory it was made in is not deleted once
// copied (PinnedSourceTx): it is packed and copied as usual and deleted once
// no one waits to read it.

// LaunchInput is an input as an attempt is handed it: the directory it is
// read from (Path), or why it cannot be had here now (Problem).
type LaunchInput struct {
	Name    string `json:"name"`
	Path    string `json:"path,omitempty"`
	Problem string `json:"problem,omitempty"`
	// Object: the data object read at Path (InputGone, when Path is not
	// there).
	Object string `json:"object,omitempty"`
}

// inputPlace is where an input can be read: on node, at path; a run's
// output directory or an object brought to a node is on storeID (served by
// whoever serves the store), an imported directory is in the namespace of
// executor (the one that packs it).
type inputPlace struct {
	node, executor, StoreID, Path string
	// object: the data object read there ("" for a run's output not yet
	// identified)
	Object string
}

// inputSource is what an input names now: its data object (objectID, ""
// while its run's output is not packed yet; packed once it is) and where it
// can be read (places), or, with none of either, why not (problem).
type inputSource struct {
	objectID string
	// packed: a durable object with its pack made (it can be brought);
	// temporal: an object that is not packed, made again instead (temporal.go)
	packed, temporal bool
	Places           []inputPlace
	problem          string
}

// on reports whether the input can be read on node.
func (src inputSource) On(node string) bool {
	for _, p := range src.Places {
		if p.node == node {
			return true
		}
	}
	return false
}

// decodeInputs reads an execution's inputs_json.
func decodeInputs(body string) ([]datainput.Input, error) {
	var inputs []datainput.Input
	if body == "" {
		return nil, nil
	}
	err := json.Unmarshal([]byte(body), &inputs)
	return inputs, err
}

// latestRunTx is the latest run of a task of a project (its newest
// execution that is not a continuation); ErrNotFound for a task the project
// does not declare or one never run.
func latestRunTx(ctx context.Context, q dbtx.Queryer, projectScopeID, task string) (string, error) {
	var runID string
	err := q.QueryRowContext(ctx, `SELECT o.execution_id FROM orchestration_task_executions o JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id
		WHERE t.project_scope_id=$1 AND t.name=$2 AND o.reason NOT IN('continuation','loss_continuation') ORDER BY o.execution_ordinal DESC LIMIT 1`, projectScopeID, task).Scan(&runID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", dbtx.ErrNotFound
	}
	return runID, err
}

func taskUnendedTx(ctx context.Context, q dbtx.Queryer, projectScopeID, task string) (string, error) {
	var state string
	err := q.QueryRowContext(ctx, `SELECT state FROM orchestration_tasks WHERE project_scope_id=$1 AND name=$2`, projectScopeID, task).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil || state != "pending" && state != "running" {
		return "", err
	}
	return state, nil
}

func InputsUnendedTx(ctx context.Context, q dbtx.Queryer, projectScopeID string, inputsJSON sql.NullString) (string, error) {
	inputs, err := decodeInputs(inputsJSON.String)
	if err != nil {
		return "", nil
	}
	for _, in := range inputs {
		if in.Task == "" {
			continue
		}
		state, err := taskUnendedTx(ctx, q, projectScopeID, in.Task)
		if err != nil {
			return "", err
		}
		if state != "" {
			return "input " + in.Name + ": the latest run of task " + in.Task + " has not ended (the task is " + state + ")", nil
		}
	}
	return "", nil
}

// InputSourceTx is what an input of an execution of a project names now
// (see inputSource).
func InputSourceTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, projectScopeID string, in datainput.Input) (inputSource, error) {
	var src inputSource
	what := ""
	runID := ""
	switch {
	case in.Task != "":
		what = "task " + in.Task
		var err error
		runID, err = latestRunTx(ctx, q, projectScopeID, in.Task)
		if errors.Is(err, dbtx.ErrNotFound) {
			return inputSource{problem: what + " has no run"}, nil
		}
		if err != nil {
			return src, err
		}
		what += "'s latest run " + runID
		if state, err := taskUnendedTx(ctx, q, projectScopeID, in.Task); err != nil {
			return src, err
		} else if state != "" {
			return inputSource{problem: what + " has not ended (the task is " + state + ")"}, nil
		}
		var state, lifecycle, sourceState string
		err = q.QueryRowContext(ctx, `SELECT id,state,lifecycle,source_state FROM data_objects WHERE kind='output' AND source_id=$1 ORDER BY created_at DESC LIMIT 1`, runID).Scan(&src.objectID, &state, &lifecycle, &sourceState)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return src, err
		}
		src.temporal = lifecycle == LifecycleTemporal
		src.packed = state == "packed" && !src.temporal
		if src.temporal && evictedOrEvicting(sourceState) {
			runID = "" // its output directory is (being) evicted
		}
	default:
		query := `SELECT id,state,lifecycle FROM data_objects WHERE project_scope_id=$1 AND name=$2 ORDER BY created_at DESC,id DESC LIMIT 1`
		arg := in.Data
		what = "data " + in.Data
		if in.Object != "" {
			query = `SELECT id,state,lifecycle FROM data_objects WHERE project_scope_id=$1 AND id=$2`
			arg, what = in.Object, "object "+in.Object
		}
		var state, lifecycle string
		err := q.QueryRowContext(ctx, query, projectScopeID, arg).Scan(&src.objectID, &state, &lifecycle)
		if errors.Is(err, sql.ErrNoRows) {
			return inputSource{problem: "the project has no " + what}, nil
		}
		if err != nil {
			return src, err
		}
		src.temporal = lifecycle == LifecycleTemporal
		src.packed = state == "packed" && !src.temporal
		var kind, sourceID, executorID, storeID, root, path, sourceState string
		var deleteSource, sourceFile bool
		if err = q.QueryRowContext(ctx, `SELECT kind,source_id,executor_id,store_id,root,source_path,source_state,delete_source,source_file FROM data_objects WHERE id=$1`, src.objectID).
			Scan(&kind, &sourceID, &executorID, &storeID, &root, &path, &sourceState, &deleteSource, &sourceFile); err != nil {
			return src, err
		}
		switch kind {
		case ObjectOutput:
			if !(src.temporal && evictedOrEvicting(sourceState)) {
				runID = sourceID
			}
		case ObjectImport:
			// in place while it is where it was imported from (not deleted,
			// nor kept for having changed since it was packed); but an input
			// is a directory: an import of one file is brought, a directory
			// holding it, on its own node as on any other (issue #27)
			if (sourceState == "present" || sourceState == SourceKept && !deleteSource) && (!sourceFile || src.temporal) {
				info, err := ExecutorInfoTx(ctx, q, executorID)
				if err != nil {
					return src, err
				}
				if importOwnership(declared, info.nodeID, storeID, root, path) == "" {
					src.Places = append(src.Places, inputPlace{node: info.nodeID, executor: executorID, Path: path, Object: src.objectID})
				}
			}
		default:
			return inputSource{problem: what + " (" + src.objectID + ") is kept scratch, not data to read"}, nil
		}
	}
	if runID != "" {
		if p, ok, err := runOutputPlaceTx(ctx, q, declared, runID); err != nil {
			return src, err
		} else if ok {
			p.Object = src.objectID
			src.Places = append(src.Places, p)
		}
	}
	if src.objectID != "" {
		err := dbtx.EachRow(ctx, q, `SELECT p.store_id,p.root,p.path,x.node_id FROM object_placements p JOIN executors x ON x.id=p.executor_id
			WHERE p.object_id=$1 AND p.state='ready' ORDER BY p.store_id`, []any{src.objectID}, func(rows *sql.Rows) error {
			var p inputPlace
			var root string
			if err := rows.Scan(&p.StoreID, &root, &p.Path, &p.node); err != nil {
				return err
			}
			for _, d := range declared {
				if d.ID == p.StoreID && d.Class == machine.StoreVolatile && d.Root == root && d.Node == p.node {
					p.Object = src.objectID
					src.Places = append(src.Places, p)
				}
			}
			return nil
		})
		if err != nil {
			return src, err
		}
		// made again (regenerate.go): read where what holds the same files is
		// too, or only (the object it was made again as stands for it then)
		var again sql.NullString
		if err := q.QueryRowContext(ctx, `SELECT regenerated_as FROM data_objects WHERE id=$1`, src.objectID).Scan(&again); err != nil {
			return src, err
		}
		if again.Valid {
			next, err := InputSourceTx(ctx, q, declared, projectScopeID, datainput.Input{Name: in.Name, Object: again.String})
			if err != nil {
				return src, err
			}
			if len(src.Places) == 0 {
				return next, nil
			}
			src.Places = append(src.Places, next.Places...)
		}
	}
	if len(src.Places) == 0 && src.objectID == "" {
		src.problem = what + " left no output here (its executor served no volatile store), nor is it packed yet"
	}
	return src, nil
}

// evictedOrEvicting reports whether a temporal object's directory is evicted
// or being evicted (evictions.go): not to be read where it was.
func evictedOrEvicting(sourceState string) bool {
	return sourceState == "evicting" || sourceState == "evicted"
}

// runOutputPlaceTx is where a run's output directory is (rank 0's), while it
// is on a volatile store as the declaration makes it.
func runOutputPlaceTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, runID string) (inputPlace, bool, error) {
	var p inputPlace
	var root, state string
	err := q.QueryRowContext(ctx, `SELECT o.store_id,o.root,o.path,o.state,o.executor_id,x.node_id FROM run_outputs o JOIN executors x ON x.id=o.executor_id
		WHERE o.run_id=$1 ORDER BY o.updated_at DESC LIMIT 1`, runID).Scan(&p.StoreID, &root, &p.Path, &state, &p.executor, &p.node)
	if errors.Is(err, sql.ErrNoRows) {
		return p, false, nil
	}
	if err != nil {
		return p, false, err
	}
	return p, state == "active" && OutputOwnership(declared, p.node, p.StoreID, root, p.Path, runID) == "", nil
}

// ResolveInputsTx is the inputs of an execution as its attempt on executor
// is handed them: each read where it is on the executor's node, in its
// namespace, or the problem.
func ResolveInputsTx(ctx context.Context, q *sql.Tx, executionID, projectScopeID, executorID string, inputsJSON sql.NullString) ([]LaunchInput, error) {
	if !inputsJSON.Valid || inputsJSON.String == "" {
		return nil, nil
	}
	inputs, err := decodeInputs(inputsJSON.String)
	if err != nil {
		return nil, fmt.Errorf("execution %s inputs: %w", executionID, err)
	}
	declared, err := DeclaredStores(ctx, q)
	if err != nil {
		return nil, err
	}
	me, err := ExecutorInfoTx(ctx, q, executorID)
	if err != nil {
		return nil, err
	}
	out := make([]LaunchInput, 0, len(inputs))
	var read []string
	for _, in := range inputs {
		li := LaunchInput{Name: in.Name}
		src, err := InputSourceTx(ctx, q, declared, projectScopeID, in)
		if err != nil {
			return nil, err
		}
		for _, p := range src.Places {
			if p.node == me.nodeID && sameNamespace(declared, p, me, executorID) {
				li.Path, li.Object = p.Path, p.Object
				if li.Object == "" {
					li.Object = src.objectID
				}
				if p.Object != "" {
					read = append(read, p.Object)
				}
				break
			}
		}
		if li.Path == "" {
			switch {
			case src.problem != "":
				li.Problem = src.problem
			case src.On(me.nodeID):
				li.Problem = "it is on node " + me.nodeID + " on a store this executor does not serve"
			default:
				li.Problem = "it is not on node " + me.nodeID + " (yet)"
			}
		}
		out = append(out, li)
	}
	return out, noteInputsReadTx(ctx, q, read)
}

// sameNamespace reports whether executor (me) reaches the path of an input
// of its node as written: on a store it serves, or an imported directory
// (every executor of a node reaches the node's paths).
func sameNamespace(declared []machine.Store, p inputPlace, me executorInfo, executorID string) bool {
	if p.StoreID != "" {
		for _, s := range declared {
			if s.ID == p.StoreID {
				return me.Serves(s, executorID)
			}
		}
		return false
	}
	return true
}

// InputsNodesTx are the nodes an execution with inputs is best planned
// onto, best first: those (by id) every input is on, then those any input is
// on (the first input's first), then the nodes the inputs' data objects were
// made on.
func InputsNodesTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, projectScopeID string, inputs []datainput.Input) ([]string, error) {
	var sources []inputSource
	for _, in := range inputs {
		src, err := InputSourceTx(ctx, q, declared, projectScopeID, in)
		if err != nil {
			return nil, err
		}
		sources = append(sources, src)
	}
	var common []string
	for _, p := range sources[0].Places {
		all := true
		for _, src := range sources[1:] {
			all = all && src.On(p.node)
		}
		if all {
			common = append(common, p.node)
		}
	}
	sort.Strings(common)
	var out []string
	seen := map[string]bool{}
	add := func(node string) {
		if node != "" && !seen[node] {
			seen[node] = true
			out = append(out, node)
		}
	}
	for _, n := range common {
		add(n)
	}
	for _, src := range sources {
		for _, p := range src.Places {
			add(p.node)
		}
	}
	for _, src := range sources {
		if src.objectID == "" {
			continue
		}
		var node string
		err := q.QueryRowContext(ctx, `SELECT x.node_id FROM data_objects d JOIN executors x ON x.id=d.executor_id WHERE d.id=$1`, src.objectID).Scan(&node)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		add(node)
	}
	return out, nil
}

type InputCost struct {
	Nodes   map[string]bool
	Bytes   int64
	Movable bool
}

func InputCostsTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, projectScopeID, inputsJSON string) ([]InputCost, bool, error) {
	inputs, err := decodeInputs(inputsJSON)
	if err != nil || len(inputs) == 0 {
		return nil, false, nil
	}
	out := make([]InputCost, 0, len(inputs))
	for _, in := range inputs {
		src, err := InputSourceTx(ctx, q, declared, projectScopeID, in)
		if err != nil {
			return nil, false, err
		}
		if src.problem != "" {
			return nil, false, nil
		}
		c := InputCost{Nodes: map[string]bool{}, Movable: src.objectID != "" && (src.packed || src.temporal && len(src.Places) > 0)}
		for _, p := range src.Places {
			c.Nodes[p.node] = true
		}
		if src.objectID != "" {
			var bytes sql.NullInt64
			if err := q.QueryRowContext(ctx, `SELECT COALESCE(content_bytes,pack_bytes) FROM data_objects WHERE id=$1`, src.objectID).Scan(&bytes); err != nil {
				return nil, false, err
			}
			c.Bytes = bytes.Int64
		}
		out = append(out, c)
	}
	return out, true, nil
}

// InputsWaitTx says why an execution with inputs is not admitted yet (""
// when it may be): an input that cannot be had at all, or one not on the
// node it is planned onto (yet: those that are packed objects are brought
// there, OrderInputFetches).
func InputsWaitTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, projectScopeID, selector, inputsJSON string) (string, error) {
	inputs, err := decodeInputs(inputsJSON)
	if err != nil {
		return "its inputs cannot be read: " + err.Error(), nil
	}
	node := selectors.Node(selector)
	var missing []string
	for _, in := range inputs {
		src, err := InputSourceTx(ctx, q, declared, projectScopeID, in)
		if err != nil {
			return "", err
		}
		switch {
		case src.problem != "":
			return "input " + in.Name + ": " + src.problem, nil
		case node == "" && len(src.Places) == 0:
			missing = append(missing, in.Name+" (on no node: name one in its executor selector)")
		case node != "" && !src.On(node) && src.temporal && src.objectID != "":
			if why, brought, err := transferWaitTx(ctx, q, src.objectID, node); err != nil {
				return "", err
			} else if brought {
				if problem, err := packProblemTx(ctx, q, src.objectID); err != nil {
					return "", err
				} else if problem != "" {
					why += "; not packed yet: " + problem
				}
				missing = append(missing, in.Name+" ("+why+")")
				continue
			}
			why, hard, err := RegenerationWaitTx(ctx, q, src.objectID, node)
			if err != nil {
				return "", err
			}
			if hard {
				return "input " + in.Name + ": " + why, nil
			}
			missing = append(missing, in.Name+" ("+why+")")
		case node != "" && !src.On(node) && src.temporal:
			missing = append(missing, in.Name+" (temporal data, not identified yet)")
		case node != "" && !src.On(node) && !src.packed:
			why := "brought to " + node + " once packed"
			if problem, err := packProblemTx(ctx, q, src.objectID); err != nil {
				return "", err
			} else if problem != "" {
				why += "; not packed yet: " + problem
			}
			missing = append(missing, in.Name+" ("+why+")")
		case node != "" && !src.On(node):
			missing = append(missing, in.Name+" (being brought to "+node+")")
		}
	}
	if len(missing) == 0 {
		return "", nil
	}
	return "waiting for its inputs: " + strings.Join(missing, ", "), nil
}

// PinnedSourceTx says why an object's source is not to be deleted yet (""
// when it may be): a task of its project that is pending or running, or an
// execution of it not yet ended, names it as an input (its task's latest
// run's output, its name, or its id).
func PinnedSourceTx(ctx context.Context, q dbtx.Queryer, objectID string) (string, error) {
	var kind, sourceID string
	var projectID, name sql.NullString
	if err := q.QueryRowContext(ctx, `SELECT kind,source_id,project_scope_id,name FROM data_objects WHERE id=$1`, objectID).Scan(&kind, &sourceID, &projectID, &name); err != nil {
		return "", err
	}
	if !projectID.Valid {
		return "", nil
	}
	// each a key and value an input names it by, as the inputs' JSON has them
	// (or names an object it was made again as, regenerate.go)
	refs := []map[string]string{{"object": objectID}}
	err := dbtx.EachRow(ctx, q, `WITH RECURSIVE before(id) AS (SELECT id FROM data_objects WHERE regenerated_as=$1
		UNION SELECT d.id FROM data_objects d JOIN before b ON d.regenerated_as=b.id) SELECT id FROM before`, []any{objectID}, func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		refs = append(refs, map[string]string{"object": id})
		return nil
	})
	if err != nil {
		return "", err
	}
	if name.Valid && name.String != "" {
		refs = append(refs, map[string]string{"data": name.String})
	}
	if kind == ObjectOutput {
		var task, taskProject string
		err := q.QueryRowContext(ctx, `SELECT t.name,t.project_scope_id FROM orchestration_task_executions o JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id
			WHERE o.execution_id=$1`, sourceID).Scan(&task, &taskProject)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
		if err == nil {
			if latest, err := latestRunTx(ctx, q, taskProject, task); err == nil && latest == sourceID {
				refs = append(refs, map[string]string{"task": task})
			}
		}
	}
	for _, ref := range refs {
		probe, err := json.Marshal([]map[string]string{ref})
		if err != nil {
			return "", err
		}
		var who string
		err = q.QueryRowContext(ctx, `SELECT name FROM orchestration_tasks WHERE project_scope_id=$1 AND state IN('pending','running')
			AND (execution_template_json::jsonb->'inputs') @> $2::jsonb LIMIT 1`, projectID.String, string(probe)).Scan(&who)
		if err == nil {
			return "task " + who + " reads it", nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
		err = q.QueryRowContext(ctx, `SELECT id FROM execution_requests WHERE project_scope_id=$1 AND state<>'terminal' AND inputs_json IS NOT NULL
			AND inputs_json::jsonb @> $2::jsonb LIMIT 1`, projectID.String, string(probe)).Scan(&who)
		if err == nil {
			return "execution " + who + " reads it", nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
	}
	return "", nil
}
