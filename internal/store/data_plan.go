package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"kairo/internal/machine"
	"kairo/internal/store/data"
	"kairo/internal/store/selectors"
)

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

func pinInputNodeTx(ctx context.Context, q *sql.Tx, project string, spec *ExecutionSpec) error {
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
					return nil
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
		return nil
	}
	var projectScopeID string
	if err := q.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, project).Scan(&projectScopeID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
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
	may, err := nodesThatMayHoldTx(ctx, q, projectScopeID, declared, spec)
	if err != nil {
		return err
	}
	node := pinChoice(best, matching, match, may)
	selector["node"] = node
	body, err := json.Marshal(selector)
	if err != nil {
		return err
	}
	spec.ExecutorSelector = body
	spec.NodeFromInputs = true
	return nil
}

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
	var rooms map[string]data.StoreRoom
	var refusals map[string]map[string]string
	for _, c := range candidates {
		if !c.nodeFromInputs || !bringsInputs(c.inputCosts) {
			continue
		}
		if rooms == nil {
			if rooms, err = inputRoomsTx(ctx, tx, declared); err != nil {
				return err
			}
			if refusals, err = data.FetchRefusalsTx(ctx, tx, declared, time.Now().Add(-data.RefusalMemory)); err != nil {
				return err
			}
		}
		c.inputRooms, c.inputRefusals = rooms, refusals
	}
	return nil
}

func bringsInputs(costs []data.InputCost) bool {
	for _, in := range costs {
		if in.Movable && in.Bring > 0 {
			return true
		}
	}
	return false
}

const roomsCacheLife = 3 * time.Second

type roomsCache struct {
	mu    sync.Mutex
	at    time.Time
	rooms map[string]data.StoreRoom
}

type roomsCacheKey struct{}

func (s *Store) WithRoomsCache(ctx context.Context) context.Context {
	return context.WithValue(ctx, roomsCacheKey{}, &s.rooms)
}

type roomsMemoKey struct{}

type roomsMemo struct {
	rooms map[string]data.StoreRoom
	set   bool
}

func withRoomsMemo(ctx context.Context) context.Context {
	return context.WithValue(ctx, roomsMemoKey{}, &roomsMemo{})
}

func inputRoomsTx(ctx context.Context, tx *sql.Tx, declared []machine.Store) (map[string]data.StoreRoom, error) {
	memo, _ := ctx.Value(roomsMemoKey{}).(*roomsMemo)
	if memo != nil && memo.set {
		return memo.rooms, nil
	}
	cache, _ := ctx.Value(roomsCacheKey{}).(*roomsCache)
	if cache != nil {
		cache.mu.Lock()
		rooms, fresh := cache.rooms, time.Since(cache.at) < roomsCacheLife
		cache.mu.Unlock()
		if rooms != nil && fresh {
			if memo != nil {
				memo.rooms, memo.set = rooms, true
			}
			return rooms, nil
		}
	}
	rooms, err := nodeRoomsTx(ctx, tx, declared)
	if err != nil {
		return nil, err
	}
	if memo != nil {
		memo.rooms, memo.set = rooms, true
	}
	if cache != nil {
		cache.mu.Lock()
		cache.rooms, cache.at = rooms, time.Now()
		cache.mu.Unlock()
	}
	return rooms, nil
}

func nodeRoomsTx(ctx context.Context, tx *sql.Tx, declared []machine.Store) (map[string]data.StoreRoom, error) {
	var nodes []string
	err := eachRow(ctx, tx, `SELECT DISTINCT node_id FROM executors WHERE enabled ORDER BY node_id`, nil, func(rows *sql.Rows) error {
		var node string
		if err := rows.Scan(&node); err != nil {
			return err
		}
		nodes = append(nodes, node)
		return nil
	})
	if err != nil {
		return nil, err
	}
	rooms := map[string]data.StoreRoom{}
	for _, node := range nodes {
		room, ok, err := data.NodeRoomTx(ctx, tx, declared, node)
		if err != nil {
			return nil, err
		}
		if ok {
			rooms[node] = room
		}
	}
	return rooms, nil
}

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

func pinNodeSpec(spec *ExecutionSpec, node string) error {
	selector, err := selectors.PinNode(spec.ExecutorSelector, node)
	if err != nil {
		return err
	}
	spec.ExecutorSelector = selector
	return nil
}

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
	_, err = tx.ExecContext(ctx, `UPDATE orchestration_task_reruns SET node_id=$1 WHERE task_scope_id=$2 AND execution_ordinal=$3`, node, taskScopeID, ordinal)
	return ordinal, err
}

func pinChoice(best, matching []string, match, may map[string]bool) string {
	can := func(n string) bool {
		v, known := may[n]
		return !known || v
	}
	if len(matching) == 0 {
		for _, n := range best {
			if can(n) {
				return n
			}
		}
		return best[0]
	}
	for _, n := range best {
		if match[n] && can(n) {
			return n
		}
	}
	for _, n := range matching {
		if can(n) {
			return n
		}
	}
	for _, n := range best {
		if match[n] {
			return n
		}
	}
	return matching[0]
}

func nodesThatMayHoldTx(ctx context.Context, tx *sql.Tx, projectScopeID string, declared []machine.Store, spec *ExecutionSpec) (map[string]bool, error) {
	m, err := loadPlanModel(ctx, tx, SchedulingPolicy{}, "")
	if err != nil {
		return nil, err
	}
	requests, err := specRequestRows(*spec)
	if err != nil {
		return nil, err
	}
	demand := demandOf(requests)
	demand.container = selectors.Container(string(spec.ExecutorSelector))
	demand.chooseStore = spec.Store == ""
	if demand.streams = spec.Streams; len(spec.Streams) != 0 {
		if err = m.loadRawRoom(ctx, tx, spec.Streams); err != nil {
			return nil, err
		}
	}
	inputs, err := json.Marshal(spec.Inputs)
	if err != nil {
		return nil, err
	}
	c := &planCandidate{demand: demand}
	if c.inputCosts, _, err = data.InputCostsTx(ctx, tx, declared, projectScopeID, string(inputs)); err != nil {
		return nil, err
	}
	if bringsInputs(c.inputCosts) {
		if c.inputRooms, err = inputRoomsTx(ctx, tx, declared); err != nil {
			return nil, err
		}
		if c.inputRefusals, err = data.FetchRefusalsTx(ctx, tx, declared, time.Now().Add(-data.RefusalMemory)); err != nil {
			return nil, err
		}
	}
	may := map[string]bool{}
	if err := eachRow(ctx, tx, `SELECT id FROM nodes`, nil, func(rows *sql.Rows) error {
		var node string
		if err := rows.Scan(&node); err != nil {
			return err
		}
		may[node] = false
		return nil
	}); err != nil {
		return nil, err
	}
	for _, e := range newPlanner(m, false).slotsFor(string(spec.ExecutorSelector), false) {
		fits, _ := inputsFit(c, e.nodeID)
		may[e.nodeID] = fits && inputsReachable(c.inputCosts, e.nodeID) && m.neverHolds(e.nodeID, demand, noneFreed) == ""
	}
	return may, nil
}
