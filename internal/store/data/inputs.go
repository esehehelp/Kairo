package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

type LaunchInput struct {
	Name    string `json:"name"`
	Path    string `json:"path,omitempty"`
	Problem string `json:"problem,omitempty"`
	Object  string `json:"object,omitempty"`
}

type inputPlace struct {
	node, executor, StoreID, Path string
	Object                        string
}

type inputSource struct {
	objectID         string
	packed, temporal bool
	Places           []inputPlace
	problem          string
}

func (src inputSource) On(node string) bool {
	for _, p := range src.Places {
		if p.node == node {
			return true
		}
	}
	return false
}

func decodeInputs(body string) ([]datainput.Input, error) {
	var inputs []datainput.Input
	if body == "" {
		return nil, nil
	}
	err := json.Unmarshal([]byte(body), &inputs)
	return inputs, err
}

func latestRunTx(ctx context.Context, q dbtx.Queryer, projectScopeID, task string) (string, error) {
	var runID string
	err := q.QueryRowContext(ctx, `SELECT o.execution_id FROM orchestration_task_executions o JOIN orchestration_tasks t ON t.task_scope_id=o.task_scope_id
		WHERE t.project_scope_id=$1 AND t.name=$2 AND o.reason NOT IN('continuation','loss_continuation','failure_continuation') ORDER BY o.execution_ordinal DESC LIMIT 1`, projectScopeID, task).Scan(&runID)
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
		if in.Task == "" || in.Checkpoint != "" {
			continue
		}
		state, err := taskUnendedTx(ctx, q, projectScopeID, in.Task)
		if err != nil {
			return "", err
		}
		if state == "" {
			continue
		}
		if _, regenerating, err := regeneratingTx(ctx, q, projectScopeID, in.Task); err != nil {
			return "", err
		} else if !regenerating {
			return "input " + in.Name + ": the latest run of task " + in.Task + " has not ended (the task is " + state + ")", nil
		}
	}
	return "", nil
}

func regeneratingTx(ctx context.Context, q dbtx.Queryer, projectScopeID, task string) (string, bool, error) {
	var objectID string
	err := q.QueryRowContext(ctx, `SELECT d.id FROM data_objects d JOIN orchestration_tasks t ON t.task_scope_id=d.producer_task_scope_id
		WHERE t.project_scope_id=$1 AND t.name=$2 AND d.regenerated_as IS NULL
		AND d.regeneration_ordinal=(SELECT MAX(o.execution_ordinal) FROM orchestration_task_executions o WHERE o.task_scope_id=t.task_scope_id AND o.reason NOT IN('continuation','loss_continuation','failure_continuation'))
		ORDER BY d.created_at DESC,d.id DESC LIMIT 1`, projectScopeID, task).Scan(&objectID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return objectID, err == nil, err
}

func InputSourceTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, projectScopeID string, in datainput.Input) (inputSource, error) {
	src, err := inputSourceTx(ctx, q, declared, projectScopeID, in, true)
	if err == nil {
		src.Places = distinctPlaces(src.Places)
	}
	return src, err
}

func distinctPlaces(places []inputPlace) []inputPlace {
	seen := map[[2]string]bool{}
	out := places[:0]
	for _, p := range places {
		key := [2]string{p.node, p.Path}
		if !seen[key] {
			seen[key] = true
			out = append(out, p)
		}
	}
	return out
}

func inputSourceTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, projectScopeID string, in datainput.Input, follow bool) (inputSource, error) {
	var src inputSource
	what := ""
	runID := ""
	switch {
	case in.Task != "" && in.Checkpoint != "":
		cp, err := CheckpointInputTx(ctx, q, projectScopeID, in)
		if err != nil {
			return src, err
		}
		switch {
		case cp.Problem != "":
			return inputSource{problem: cp.Problem}, nil
		case cp.Wait != "":
			return inputSource{problem: cp.Wait}, nil
		}
		src.objectID, src.packed = cp.Head, true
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
			again, regenerating, err := regeneratingTx(ctx, q, projectScopeID, in.Task)
			if err != nil {
				return src, err
			}
			if !regenerating {
				return inputSource{problem: what + " has not ended (the task is " + state + ")"}, nil
			}
			return inputSourceTx(ctx, q, declared, projectScopeID, datainput.Input{Name: in.Name, Object: again}, follow)
		}
		var state, lifecycle, sourceState string
		err = q.QueryRowContext(ctx, `SELECT id,state,lifecycle,source_state FROM data_objects WHERE kind='output' AND source_id=$1 ORDER BY created_at DESC LIMIT 1`, runID).Scan(&src.objectID, &state, &lifecycle, &sourceState)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return src, err
		}
		src.temporal = lifecycle == LifecycleTemporal
		src.packed = state == "packed" && !src.temporal
		if src.temporal && evictedOrEvicting(sourceState) {
			runID = ""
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
		var again sql.NullString
		if err := q.QueryRowContext(ctx, `SELECT regenerated_as FROM data_objects WHERE id=$1`, src.objectID).Scan(&again); err != nil {
			return src, err
		}
		if again.Valid && follow {
			next, err := inputSourceTx(ctx, q, declared, projectScopeID, datainput.Input{Name: in.Name, Object: again.String}, true)
			if err != nil {
				return src, err
			}
			if len(src.Places) == 0 {
				return next, nil
			}
			src.Places = append(src.Places, next.Places...)
		}
		if !again.Valid && follow {
			var earlier []string
			err := dbtx.EachRow(ctx, q, `WITH RECURSIVE before(id) AS (SELECT id FROM data_objects WHERE regenerated_as=$1
				UNION SELECT d.id FROM data_objects d JOIN before b ON d.regenerated_as=b.id) SELECT id FROM before ORDER BY id`, []any{src.objectID}, func(rows *sql.Rows) error {
				var id string
				if err := rows.Scan(&id); err != nil {
					return err
				}
				earlier = append(earlier, id)
				return nil
			})
			if err != nil {
				return src, err
			}
			for _, id := range earlier {
				was, err := inputSourceTx(ctx, q, declared, projectScopeID, datainput.Input{Name: in.Name, Object: id}, false)
				if err != nil {
					return src, err
				}
				if was.problem == "" {
					src.Places = append(src.Places, was.Places...)
				}
			}
		}
	}
	if len(src.Places) == 0 && src.objectID == "" {
		src.problem = what + " left no output here (its executor served no volatile store), nor is it packed yet"
	}
	return src, nil
}

func evictedOrEvicting(sourceState string) bool {
	return sourceState == "evicting" || sourceState == "evicted"
}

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
	Nodes    map[string]bool
	Bytes    int64
	Bring    int64
	Movable  bool
	ObjectID string
	Name     string
	Copies   []InputCopy
}

type InputCopy struct {
	Node, Object string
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
		c := InputCost{Nodes: map[string]bool{}, Movable: src.objectID != "" && (src.packed || src.temporal && len(src.Places) > 0), ObjectID: src.objectID, Name: in.Name}
		for _, p := range src.Places {
			c.Nodes[p.node] = true
			if p.Object != "" && !slices.Contains(c.Copies, InputCopy{Node: p.node, Object: p.Object}) {
				c.Copies = append(c.Copies, InputCopy{Node: p.node, Object: p.Object})
			}
		}
		if src.objectID != "" {
			var content, pack sql.NullInt64
			if err := q.QueryRowContext(ctx, `SELECT content_bytes,pack_bytes FROM data_objects WHERE id=$1`, src.objectID).Scan(&content, &pack); err != nil {
				return nil, false, err
			}
			c.Bytes = content.Int64
			if !content.Valid {
				c.Bytes = pack.Int64
			}
			c.Bring = bringBytes(content, pack)
			chain, listed, err := snapshotChainTx(ctx, q, src.objectID)
			if err != nil {
				return nil, false, err
			}
			if listed {
				for _, p := range chain {
					c.Bytes += p.ContentBytes
					c.Bring += p.PackBytes + p.ContentBytes
				}
			}
		}
		out = append(out, c)
	}
	return out, true, nil
}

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
			if why, brought, err := transferWaitTx(ctx, q, declared, src.objectID, node); err != nil {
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
			if why, err := chainsRefusedTx(ctx, q, declared, src.objectID, node); err != nil {
				return "", err
			} else if why != "" {
				missing = append(missing, in.Name+" ("+why+")")
				continue
			}
			missing = append(missing, in.Name+" (being brought to "+node+")")
		}
	}
	if len(missing) == 0 {
		return "", nil
	}
	return "waiting for its inputs: " + strings.Join(missing, ", "), nil
}

func PinnedSourceTx(ctx context.Context, q dbtx.Queryer, objectID string) (string, error) {
	return pinnedSourceTx(ctx, q, objectID, "")
}

func PinnedSourceOnNodeTx(ctx context.Context, q dbtx.Queryer, objectID, nodeID string) (string, error) {
	return pinnedSourceTx(ctx, q, objectID, nodeID)
}

const readerOnNode = ` AND ($3='' OR COALESCE(executor_selector_json::jsonb->>'node','') IN('',$3)
	AND NOT EXISTS(SELECT 1 FROM leases l JOIN executors x ON x.id=l.executor_id WHERE l.execution_id=execution_requests.id AND l.state IN('reserved','prepared','active','releasing') AND x.node_id<>$3))`

func RawPinnedOnNodeTx(ctx context.Context, q dbtx.Queryer, sha256, nodeID string) (string, error) {
	var who string
	err := q.QueryRowContext(ctx, `SELECT id FROM execution_requests WHERE state<>'terminal' AND streams_json IS NOT NULL AND strpos(streams_json,$1)>0`+strings.ReplaceAll(readerOnNode, "$3", "$2")+` LIMIT 1`, sha256, nodeID).Scan(&who)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return "execution " + who + " streams it", nil
}

func pinnedSourceTx(ctx context.Context, q dbtx.Queryer, objectID, nodeID string) (string, error) {
	var kind, sourceID string
	var projectID, name sql.NullString
	if err := q.QueryRowContext(ctx, `SELECT kind,source_id,project_scope_id,name FROM data_objects WHERE id=$1`, objectID).Scan(&kind, &sourceID, &projectID, &name); err != nil {
		return "", err
	}
	if !projectID.Valid {
		return "", nil
	}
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
	if kind == ObjectRunSnapshot {
		more, err := checkpointRefsTx(ctx, q, objectID)
		if err != nil {
			return "", err
		}
		refs = append(refs, more...)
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
			AND inputs_json::jsonb @> $2::jsonb`+readerOnNode+` LIMIT 1`, projectID.String, string(probe), nodeID).Scan(&who)
		if err == nil {
			return "execution " + who + " reads it", nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
	}
	return "", nil
}
