package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"sort"
	"time"

	"kairo/internal/datainput"
	"kairo/internal/machine"
	"kairo/internal/orchestration"
	"kairo/internal/store/dbtx"
	"kairo/internal/store/selectors"
)

type storeCandidate struct {
	order    EvictionOrder
	lastUsed time.Time
	pin      string
	nodeID   string
}

type taskTemplate struct {
	Inputs      []datainput.Input                `json:"inputs"`
	Executor    json.RawMessage                  `json:"executor"`
	Exclusive   []orchestration.ExclusiveRequest `json:"exclusive"`
	Regenerable bool                             `json:"regenerable"`
}

func parseTimeOrZero(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

func baseRunID(sourceID string) string {
	if m := rankRun.FindStringSubmatch(sourceID); m != nil {
		return m[1]
	}
	return sourceID
}

func medianFloat(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	cp := slices.Clone(values)
	slices.Sort(cp)
	n := len(cp)
	if n%2 == 1 {
		return cp[n/2]
	}
	return (cp[n/2-1] + cp[n/2]) / 2
}

func loadValueGraphTx(ctx context.Context, q dbtx.Queryer, declared []machine.Store, candidates []storeCandidate, projectFilter string, halfLife time.Duration) (*ValueGraph, error) {
	nowTime := time.Now().UTC()
	if halfLife <= 0 {
		halfLife = DefaultEvictionHalfLife
	}
	g := &ValueGraph{
		Now:      nowTime,
		HalfLife: halfLife,
		Objects:  map[string]*ValueObject{},
		RawPeers: map[string][]string{},
	}

	declaredByID := make(map[string]machine.Store, len(declared))
	for _, d := range declared {
		declaredByID[d.ID] = d
	}

	perf, err := loadValuePerfTx(ctx, q)
	if err != nil {
		return nil, err
	}
	g.LinkBPS = perf.link

	type execRow struct {
		nodeID string
		attrs  string
	}
	var execRows []execRow
	err = dbtx.EachRow(ctx, q, `SELECT node_id,attributes_json FROM executors WHERE enabled ORDER BY node_id,id`, nil, func(rows *sql.Rows) error {
		var r execRow
		if err := rows.Scan(&r.nodeID, &r.attrs); err != nil {
			return err
		}
		execRows = append(execRows, r)
		return nil
	})
	if err != nil {
		return nil, err
	}

	nodeGPUSpeed := map[string]float64{}
	gpuSum := map[string]float64{}
	gpuCount := map[string]int{}
	err = dbtx.EachRow(ctx, q, `SELECT node_id,stable_identity FROM resource_instances WHERE admin_state='enabled' AND kind='gpu'`, nil, func(rows *sql.Rows) error {
		var nodeID, device string
		if err := rows.Scan(&nodeID, &device); err != nil {
			return err
		}
		if v, ok := perf.gpu[device]; ok && v > 0 {
			gpuSum[nodeID] += v
			gpuCount[nodeID]++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for node, sum := range gpuSum {
		if gpuCount[node] > 0 {
			nodeGPUSpeed[node] = sum / float64(gpuCount[node])
		}
	}
	g.NodeSpeed = func(node string, usesGPU bool) float64 {
		if usesGPU {
			return nodeGPUSpeed[node]
		}
		return perf.cpu[node]
	}

	var candObjectIDs, candRawSHAs []string
	candObjSet := map[string]bool{}
	candRawSet := map[string]bool{}
	candLocMap := map[locationKey]storeCandidate{}
	for _, c := range candidates {
		loc := ObjectLocation{
			EvictKind:    c.order.Kind,
			ObjectID:     c.order.ObjectID,
			StoreID:      c.order.StoreID,
			NodeID:       c.nodeID,
			Bytes:        c.order.Bytes,
			LastUsed:     c.lastUsed,
			PinnedReason: c.pin,
			Order:        c.order,
		}
		candLocMap[loc.key()] = c
		g.Locations = append(g.Locations, loc)
		switch c.order.Kind {
		case EvictPlacement, EvictTemporal:
			if !candObjSet[c.order.ObjectID] {
				candObjSet[c.order.ObjectID] = true
				candObjectIDs = append(candObjectIDs, c.order.ObjectID)
			}
		case EvictRaw:
			if !candRawSet[c.order.ObjectID] {
				candRawSet[c.order.ObjectID] = true
				candRawSHAs = append(candRawSHAs, c.order.ObjectID)
			}
		}
	}

	if len(candRawSHAs) > 0 {
		err = dbtx.EachRow(ctx, q, `SELECT DISTINCT r.sha256,x.node_id FROM raw_placements r JOIN executors x ON x.id=r.executor_id
			WHERE r.state='ready' AND r.sha256=ANY($1::text[]) ORDER BY r.sha256,x.node_id`, []any{candRawSHAs}, func(rows *sql.Rows) error {
			var sha, node string
			if err := rows.Scan(&sha, &node); err != nil {
				return err
			}
			g.RawPeers[sha] = append(g.RawPeers[sha], node)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	if len(candObjectIDs) == 0 && projectFilter == "" {
		return g, nil
	}

	var projectIDs []string
	projectSet := map[string]bool{}
	if projectFilter != "" {
		var pid string
		err := q.QueryRowContext(ctx, `SELECT id FROM coordination_scopes WHERE kind='project' AND external_key=$1`, projectFilter).Scan(&pid)
		if err != nil && err != sql.ErrNoRows {
			return nil, err
		}
		if pid != "" {
			projectSet[pid] = true
			projectIDs = append(projectIDs, pid)
		}
	}
	if len(candObjectIDs) > 0 {
		err = dbtx.EachRow(ctx, q, `SELECT DISTINCT COALESCE(project_scope_id,'') FROM data_objects WHERE id=ANY($1::text[])`, []any{candObjectIDs}, func(rows *sql.Rows) error {
			var pid string
			if err := rows.Scan(&pid); err != nil {
				return err
			}
			if pid != "" && !projectSet[pid] {
				projectSet[pid] = true
				projectIDs = append(projectIDs, pid)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	type objMeta struct {
		obj           *ValueObject
		projectScope  string
		sourceID      string
		storeID       string
		root          string
		nodeID        string
		sourceState   string
		regeneratedAs string
		packOnNode    bool
	}
	metas := map[string]*objMeta{}
	allObjectIDs := []string{}
	producerHasProblem := map[string]string{}

	objQuery := `SELECT d.id,d.kind,d.lifecycle,COALESCE(d.project_scope_id,''),COALESCE(p.external_key,''),COALESCE(d.name,''),d.source_id,d.store_id,d.root,x.node_id,
		d.source_state,COALESCE(d.content_bytes,0),COALESCE(d.pack_bytes,0),COALESCE(d.producer_task_scope_id,''),COALESCE(d.regeneration_problem,''),
		COALESCE(d.regenerated_as,''),COALESCE(d.last_used_at,''),d.created_at,d.dropped_at IS NOT NULL,` + PackOnNodeSQL + `
		FROM data_objects d JOIN executors x ON x.id=d.executor_id LEFT JOIN coordination_scopes p ON p.id=d.project_scope_id
		WHERE d.state='packed' AND d.kind<>'output-move'`
	var objArgs []any
	if len(projectIDs) > 0 && len(candObjectIDs) > 0 {
		objQuery += ` AND (d.project_scope_id=ANY($1::text[]) OR d.id=ANY($2::text[]))`
		objArgs = []any{projectIDs, candObjectIDs}
	} else if len(projectIDs) > 0 {
		objQuery += ` AND d.project_scope_id=ANY($1::text[])`
		objArgs = []any{projectIDs}
	} else if len(candObjectIDs) > 0 {
		objQuery += ` AND d.id=ANY($1::text[])`
		objArgs = []any{candObjectIDs}
	}
	objQuery += ` ORDER BY d.created_at,d.id`

	err = dbtx.EachRow(ctx, q, objQuery, objArgs, func(rows *sql.Rows) error {
		var m objMeta
		var lastUsed, created, regenProblem string
		o := &ValueObject{Reproducible: true}
		if err := rows.Scan(&o.ID, &o.Kind, &o.Lifecycle, &m.projectScope, &o.Project, &o.Name, &m.sourceID, &m.storeID, &m.root, &m.nodeID,
			&m.sourceState, &o.ContentBytes, &o.PackBytes, &o.ProducerTaskID, &regenProblem, &m.regeneratedAs, &lastUsed, &created, &o.Dropped, &m.packOnNode); err != nil {
			return err
		}
		o.CreatedAt = parseTimeOrZero(created)
		o.LastUsedAt = parseTimeOrZero(lastUsed)
		if regenProblem != "" {
			o.Reproducible = false
			o.NonReproducibleReason = regenProblem
			if o.ProducerTaskID != "" && producerHasProblem[o.ProducerTaskID] == "" {
				producerHasProblem[o.ProducerTaskID] = regenProblem
			}
		}
		m.obj = o
		metas[o.ID] = &m
		g.Objects[o.ID] = o
		allObjectIDs = append(allObjectIDs, o.ID)
		return nil
	})
	if err != nil {
		return nil, err
	}

	if len(allObjectIDs) == 0 {
		return g, nil
	}

	for _, m := range metas {
		o := m.obj
		if o.ProducerTaskID != "" && o.Reproducible {
			if problem := producerHasProblem[o.ProducerTaskID]; problem != "" {
				o.Reproducible = false
				o.NonReproducibleReason = problem
			}
		}
		if o.Lifecycle == LifecycleTemporal && m.sourceState == SourcePresent {
			key := locationKey{evictKind: EvictTemporal, storeID: m.storeID, objectID: o.ID}
			if _, exists := candLocMap[key]; !exists {
				if d, ok := declaredByID[m.storeID]; ok && d.Class == machine.StoreVolatile && d.Root == m.root && d.MovedFrom == "" {
					g.Locations = append(g.Locations, ObjectLocation{
						EvictKind: EvictTemporal,
						ObjectID:  o.ID,
						StoreID:   m.storeID,
						NodeID:    m.nodeID,
						Bytes:     o.ContentBytes,
						LastUsed:  o.lastActive(),
					})
				}
			}
		}
		if m.packOnNode && o.Lifecycle == LifecycleDurable {
			g.Locations = append(g.Locations, ObjectLocation{
				EvictKind:  "pack",
				ObjectID:   o.ID,
				StoreID:    m.storeID,
				NodeID:     m.nodeID,
				Bytes:      o.transferBytes(),
				PackSource: true,
			})
		}
	}

	err = dbtx.EachRow(ctx, q, `SELECT p.object_id,p.store_id,p.root,x.node_id,COALESCE(p.bytes,0),p.created_at FROM object_placements p JOIN executors x ON x.id=p.executor_id
		WHERE p.state='ready' AND p.object_id=ANY($1::text[])`, []any{allObjectIDs}, func(rows *sql.Rows) error {
		var oid, storeID, root, nodeID, created string
		var bytes int64
		if err := rows.Scan(&oid, &storeID, &root, &nodeID, &bytes, &created); err != nil {
			return err
		}
		d, ok := declaredByID[storeID]
		if !ok || d.Class != machine.StoreVolatile || d.Root != root || d.MovedFrom != "" {
			return nil
		}
		key := locationKey{evictKind: EvictPlacement, storeID: storeID, objectID: oid}
		if _, exists := candLocMap[key]; exists {
			return nil
		}
		lu := parseTimeOrZero(created)
		if obj := g.Objects[oid]; obj != nil && obj.lastActive().After(lu) {
			lu = obj.lastActive()
		}
		g.Locations = append(g.Locations, ObjectLocation{
			EvictKind: EvictPlacement,
			ObjectID:  oid,
			StoreID:   storeID,
			NodeID:    nodeID,
			Bytes:     bytes,
			LastUsed:  lu,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}

	err = dbtx.EachRow(ctx, q, `SELECT c.object_id,c.store_id,c.root FROM object_copies c
		WHERE c.state='verified' AND c.check_problem IS NULL AND c.object_id=ANY($1::text[])`, []any{allObjectIDs}, func(rows *sql.Rows) error {
		var oid, storeID, root string
		if err := rows.Scan(&oid, &storeID, &root); err != nil {
			return err
		}
		d, ok := declaredByID[storeID]
		if !ok || d.Class != machine.StoreDurable || d.Root != root || d.MovedFrom != "" {
			return nil
		}
		var bytes int64
		if obj := g.Objects[oid]; obj != nil {
			bytes = obj.transferBytes()
		}
		g.Locations = append(g.Locations, ObjectLocation{
			EvictKind: "durable",
			ObjectID:  oid,
			StoreID:   storeID,
			NodeID:    d.Node,
			Bytes:     bytes,
			Durable:   true,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}

	canonical := func(id string) string {
		seen := map[string]bool{}
		cur := id
		for !seen[cur] {
			seen[cur] = true
			m := metas[cur]
			if m == nil || m.regeneratedAs == "" || metas[m.regeneratedAs] == nil {
				break
			}
			cur = m.regeneratedAs
		}
		return cur
	}

	byProjectName := map[[2]string][]*objMeta{}
	for _, m := range metas {
		if m.projectScope != "" && m.obj.Name != "" {
			key := [2]string{m.projectScope, m.obj.Name}
			byProjectName[key] = append(byProjectName[key], m)
		}
	}

	type taskInfo struct {
		scopeID      string
		projectScope string
		name         string
		state        string
		tpl          taskTemplate
		eligible     []string
		usesGPU      bool
	}
	tasksByScope := map[string]*taskInfo{}

	taskQuery := `SELECT task_scope_id,project_scope_id,name,state,execution_template_json FROM orchestration_tasks`
	var taskArgs []any
	if len(projectIDs) > 0 {
		taskQuery += ` WHERE project_scope_id=ANY($1::text[])`
		taskArgs = []any{projectIDs}
	}
	err = dbtx.EachRow(ctx, q, taskQuery, taskArgs, func(rows *sql.Rows) error {
		var ti taskInfo
		var body string
		if err := rows.Scan(&ti.scopeID, &ti.projectScope, &ti.name, &ti.state, &body); err != nil {
			return err
		}
		_ = json.Unmarshal([]byte(body), &ti.tpl)
		for _, ex := range ti.tpl.Exclusive {
			if ex.Kind == "gpu" && ex.Count > 0 {
				ti.usesGPU = true
			}
		}
		if len(ti.tpl.Executor) > 0 {
			sel := string(ti.tpl.Executor)
			nodeSet := map[string]bool{}
			for _, er := range execRows {
				if !nodeSet[er.nodeID] && selectors.Matches(sel, er.nodeID, er.attrs) {
					nodeSet[er.nodeID] = true
					ti.eligible = append(ti.eligible, er.nodeID)
				}
			}
		}
		tasksByScope[ti.scopeID] = &ti
		return nil
	})
	if err != nil {
		return nil, err
	}

	byProjectTask := map[[2]string][]*objMeta{}
	execTaskName := map[string]string{}

	var runIDs []string
	runIDSet := map[string]bool{}
	for _, m := range metas {
		if m.obj.Kind == ObjectOutput && m.sourceID != "" {
			base := baseRunID(m.sourceID)
			if !runIDSet[base] {
				runIDSet[base] = true
				runIDs = append(runIDs, base)
			}
		}
	}

	execInputs := map[string][]datainput.Input{}
	execObservedInputs := map[string][]string{}
	execDuration := map[string]float64{}
	execNode := map[string]string{}
	execUsesGPU := map[string]bool{}
	execSelector := map[string]string{}

	if len(runIDs) > 0 {
		err = dbtx.EachRow(ctx, q, `SELECT e.id,COALESCE(t.name,''),COALESCE(e.inputs_json,''),e.executor_selector_json,
			COALESCE((SELECT SUM(EXTRACT(EPOCH FROM (a.exited_at::timestamptz-a.started_at::timestamptz))) FROM attempts a
				JOIN execution_requests re ON re.id=a.execution_id
				LEFT JOIN orchestration_task_executions ote ON ote.execution_id=re.id
				LEFT JOIN orchestration_task_executions base_ote ON base_ote.execution_id=e.id
				WHERE (re.id=e.id OR (base_ote.task_scope_id IS NOT NULL AND ote.task_scope_id=base_ote.task_scope_id AND ote.execution_ordinal>=base_ote.execution_ordinal
					AND ote.reason IN('continuation','loss_continuation','failure_continuation')
					AND NOT EXISTS(SELECT 1 FROM orchestration_task_executions mid WHERE mid.task_scope_id=base_ote.task_scope_id
						AND mid.execution_ordinal>base_ote.execution_ordinal AND mid.execution_ordinal<ote.execution_ordinal
						AND mid.reason NOT IN('continuation','loss_continuation','failure_continuation'))))
				AND a.started_at IS NOT NULL AND a.exited_at IS NOT NULL),0)::double precision,
			COALESCE((SELECT x.node_id FROM attempts a JOIN executors x ON x.id=a.executor_id WHERE a.execution_id=e.id ORDER BY a.started_at DESC NULLS LAST LIMIT 1),''),
			EXISTS(SELECT 1 FROM resource_requests rr WHERE rr.execution_id=e.id AND rr.kind='gpu' AND rr.quantity>0),
			COALESCE((SELECT a.inputs_json FROM attempts a WHERE a.execution_id=e.id AND a.inputs_json IS NOT NULL ORDER BY a.authorized_at DESC NULLS LAST LIMIT 1),'')
			FROM execution_requests e LEFT JOIN orchestration_tasks t ON t.task_scope_id=e.task_scope_id
			WHERE e.id=ANY($1::text[])`, []any{runIDs}, func(rows *sql.Rows) error {
			var eid, tname, inJSON, selJSON, node, attInputs string
			var seconds float64
			var gpu bool
			if err := rows.Scan(&eid, &tname, &inJSON, &selJSON, &seconds, &node, &gpu, &attInputs); err != nil {
				return err
			}
			execTaskName[eid] = tname
			execSelector[eid] = selJSON
			if seconds > 0 {
				execDuration[eid] = seconds
			}
			execNode[eid] = node
			execUsesGPU[eid] = gpu
			if inJSON != "" {
				if parsed, err := decodeInputs(inJSON); err == nil {
					execInputs[eid] = parsed
				}
			}
			if attInputs != "" {
				var launched []LaunchInput
				if json.Unmarshal([]byte(attInputs), &launched) == nil {
					for _, li := range launched {
						if li.Object != "" {
							execObservedInputs[eid] = append(execObservedInputs[eid], li.Object)
						}
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	taskScopeIDs := make([]string, 0, len(tasksByScope))
	for sid := range tasksByScope {
		taskScopeIDs = append(taskScopeIDs, sid)
	}
	taskMedianSec := map[string]float64{}
	taskLastNode := map[string]string{}
	if len(taskScopeIDs) > 0 {
		byTaskRuns := map[string][]float64{}
		err = dbtx.EachRow(ctx, q, `SELECT e.task_scope_id,
			EXTRACT(EPOCH FROM (a.exited_at::timestamptz-a.started_at::timestamptz))::double precision,
			x.node_id
			FROM execution_requests e JOIN attempts a ON a.execution_id=e.id JOIN executors x ON x.id=a.executor_id
			WHERE e.task_scope_id=ANY($1::text[]) AND e.state='terminal' AND e.terminal_cause='process_exit'
			AND a.exit_code=0 AND a.exit_signal IS NULL AND a.started_at IS NOT NULL AND a.exited_at IS NOT NULL
			ORDER BY a.exited_at,e.id`, []any{taskScopeIDs}, func(rows *sql.Rows) error {
			var sid, node string
			var secs float64
			if err := rows.Scan(&sid, &secs, &node); err != nil {
				return err
			}
			if secs > 0 {
				list := append(byTaskRuns[sid], secs)
				if len(list) > 5 {
					list = list[1:]
				}
				byTaskRuns[sid] = list
				taskLastNode[sid] = node
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		for sid, list := range byTaskRuns {
			taskMedianSec[sid] = medianFloat(list)
		}
	}

	for _, m := range metas {
		o := m.obj
		if o.Kind == ObjectOutput {
			base := baseRunID(m.sourceID)
			if tname := execTaskName[base]; tname != "" {
				o.Task = tname
				if m.projectScope != "" {
					key := [2]string{m.projectScope, tname}
					byProjectTask[key] = append(byProjectTask[key], m)
				}
			}
		} else if o.ProducerTaskID != "" {
			if ti := tasksByScope[o.ProducerTaskID]; ti != nil {
				o.Task = ti.name
				if m.projectScope != "" {
					key := [2]string{m.projectScope, ti.name}
					byProjectTask[key] = append(byProjectTask[key], m)
				}
			}
		}
	}

	resolveInput := func(projectScope string, in datainput.Input, before time.Time) string {
		if in.Object != "" {
			id := canonical(in.Object)
			if g.Objects[id] != nil {
				return id
			}
			return in.Object
		}
		pickLatest := func(list []*objMeta) string {
			var best *objMeta
			for _, cand := range list {
				if !before.IsZero() && cand.obj.CreatedAt.After(before) {
					continue
				}
				if best == nil || cand.obj.CreatedAt.After(best.obj.CreatedAt) || cand.obj.CreatedAt.Equal(best.obj.CreatedAt) && cand.obj.ID > best.obj.ID {
					best = cand
				}
			}
			if best == nil && len(list) > 0 {
				best = list[len(list)-1]
			}
			if best == nil {
				return ""
			}
			return canonical(best.obj.ID)
		}
		if in.Data != "" {
			return pickLatest(byProjectName[[2]string{projectScope, in.Data}])
		}
		if in.Task != "" {
			return pickLatest(byProjectTask[[2]string{projectScope, in.Task}])
		}
		return ""
	}

	for _, m := range metas {
		o := m.obj
		if o.ProducerTaskID != "" {
			ti := tasksByScope[o.ProducerTaskID]
			if ti == nil {
				o.ProducerMissing = true
			} else {
				o.UsesGPU = ti.usesGPU
				o.EligibleNodes = ti.eligible
			}
		}
		if o.Kind == ObjectOutput {
			base := baseRunID(m.sourceID)
			if secs, ok := execDuration[base]; ok && secs > 0 {
				o.ExecSeconds = secs
				o.ExecKnown = true
				o.ExecNode = execNode[base]
			}
			if execUsesGPU[base] {
				o.UsesGPU = true
			}
			if len(o.EligibleNodes) == 0 && execSelector[base] != "" {
				sel := execSelector[base]
				nodeSet := map[string]bool{}
				for _, er := range execRows {
					if !nodeSet[er.nodeID] && selectors.Matches(sel, er.nodeID, er.attrs) {
						nodeSet[er.nodeID] = true
						o.EligibleNodes = append(o.EligibleNodes, er.nodeID)
					}
				}
			}
			edgeSet := map[string]bool{}
			for _, inID := range execObservedInputs[base] {
				cid := canonical(inID)
				if cid != "" && cid != o.ID && !edgeSet[cid] {
					edgeSet[cid] = true
					o.Inputs = append(o.Inputs, cid)
				}
			}
			if len(o.Inputs) == 0 {
				for _, in := range execInputs[base] {
					if resolved := resolveInput(m.projectScope, in, o.CreatedAt); resolved != "" && resolved != o.ID && !edgeSet[resolved] {
						edgeSet[resolved] = true
						o.Inputs = append(o.Inputs, resolved)
					}
				}
			}
		}
		if !o.ExecKnown && o.ProducerTaskID != "" {
			if med, ok := taskMedianSec[o.ProducerTaskID]; ok && med > 0 {
				o.ExecSeconds = med
				o.ExecKnown = true
				o.ExecNode = taskLastNode[o.ProducerTaskID]
			}
		}
		if len(o.Inputs) == 0 && o.ProducerTaskID != "" {
			if ti := tasksByScope[o.ProducerTaskID]; ti != nil {
				edgeSet := map[string]bool{}
				for _, in := range ti.tpl.Inputs {
					if resolved := resolveInput(m.projectScope, in, o.CreatedAt); resolved != "" && resolved != o.ID && !edgeSet[resolved] {
						edgeSet[resolved] = true
						o.Inputs = append(o.Inputs, resolved)
					}
				}
			}
		}
	}

	pendingCounts := map[[2]string]int{}
	pendingTasksCounted := map[string]bool{}
	for _, ti := range tasksByScope {
		if ti.state != "pending" && ti.state != "running" {
			continue
		}
		if len(ti.tpl.Inputs) == 0 {
			continue
		}
		pendingTasksCounted[ti.scopeID] = true
		node := selectors.Node(string(ti.tpl.Executor))
		seen := map[string]bool{}
		for _, in := range ti.tpl.Inputs {
			if resolved := resolveInput(ti.projectScope, in, time.Time{}); resolved != "" && !seen[resolved] {
				seen[resolved] = true
				pendingCounts[[2]string{resolved, node}]++
			}
		}
	}

	waitQuery := `SELECT COALESCE(project_scope_id,''),COALESCE(task_scope_id,''),executor_selector_json,inputs_json FROM execution_requests
		WHERE state IN('waiting','authorized','started') AND inputs_json IS NOT NULL`
	var waitArgs []any
	if len(projectIDs) > 0 {
		waitQuery += ` AND project_scope_id=ANY($1::text[])`
		waitArgs = []any{projectIDs}
	}
	err = dbtx.EachRow(ctx, q, waitQuery, waitArgs, func(rows *sql.Rows) error {
		var pscope, tscope, sel, inJSON string
		if err := rows.Scan(&pscope, &tscope, &sel, &inJSON); err != nil {
			return err
		}
		if tscope != "" && pendingTasksCounted[tscope] {
			return nil
		}
		inputs, err := decodeInputs(inJSON)
		if err != nil {
			return nil
		}
		node := selectors.Node(sel)
		seen := map[string]bool{}
		for _, in := range inputs {
			if resolved := resolveInput(pscope, in, time.Time{}); resolved != "" && !seen[resolved] {
				seen[resolved] = true
				pendingCounts[[2]string{resolved, node}]++
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	for key, cnt := range pendingCounts {
		g.Pending = append(g.Pending, PendingDemand{ObjectID: key[0], NodeID: key[1], Count: cnt})
	}
	sort.Slice(g.Pending, func(i, j int) bool {
		if g.Pending[i].ObjectID != g.Pending[j].ObjectID {
			return g.Pending[i].ObjectID < g.Pending[j].ObjectID
		}
		return g.Pending[i].NodeID < g.Pending[j].NodeID
	})

	return g, nil
}

type valuePerf struct {
	gpu      map[string]float64
	cpu      map[string]float64
	links    map[[2]string]float64
	directed map[[2]string]float64
}

func valueLinkKey(a, b string) [2]string {
	if b < a {
		a, b = b, a
	}
	return [2]string{a, b}
}

func (p *valuePerf) link(a, b string) float64 {
	if p != nil {
		if v, ok := p.directed[[2]string{a, b}]; ok && v > 0 {
			return v
		}
		if v, ok := p.links[valueLinkKey(a, b)]; ok && v > 0 {
			return v
		}
	}
	return 100e6
}

func loadValuePerfTx(ctx context.Context, q dbtx.Queryer) (*valuePerf, error) {
	p := &valuePerf{gpu: map[string]float64{}, cpu: map[string]float64{}, links: map[[2]string]float64{}, directed: map[[2]string]float64{}}
	if err := dbtx.EachRow(ctx, q, `SELECT src_node,dst_node,bytes_per_second FROM fabric_links WHERE bytes_per_second IS NOT NULL AND bytes_per_second>0`, nil, func(rows *sql.Rows) error {
		var src, dst string
		var bps float64
		if err := rows.Scan(&src, &dst, &bps); err != nil {
			return err
		}
		p.directed[[2]string{src, dst}] = bps
		return nil
	}); err != nil {
		return nil, err
	}
	err := dbtx.EachRow(ctx, q, `SELECT DISTINCT ON (r.class,r.device_id,r.node_id,COALESCE(r.peer_node_id,''),p.kind) r.class,r.device_id,r.node_id,COALESCE(r.peer_node_id,''),p.kind,p.metrics_json
		FROM bench_points p JOIN bench_runs r ON r.id=p.run_id
		WHERE r.state='finished' AND p.valid AND (r.class='gpu' AND p.kind='gemm' AND p.phase='reference' OR r.class='cpu' AND p.kind='cpu-compute' AND p.phase='reference'
			OR r.class='network' AND p.kind IN('net-bandwidth-send','net-bandwidth-recv'))
		ORDER BY r.class,r.device_id,r.node_id,COALESCE(r.peer_node_id,''),p.kind,r.created_at DESC,p.measured_at DESC`, nil, func(rows *sql.Rows) error {
		var class, device, node, peer, kind, body string
		if err := rows.Scan(&class, &device, &node, &peer, &kind, &body); err != nil {
			return err
		}
		var metrics struct {
			WorkPerSecond float64 `json:"work_per_second"`
		}
		if json.Unmarshal([]byte(body), &metrics) != nil || metrics.WorkPerSecond <= 0 {
			return nil
		}
		switch class {
		case "gpu":
			p.gpu[device] = metrics.WorkPerSecond
		case "cpu":
			p.cpu[node] = metrics.WorkPerSecond
		case "network":
			if peer == "" || peer == node {
				return nil
			}
			key := valueLinkKey(node, peer)
			if have, ok := p.links[key]; !ok || metrics.WorkPerSecond < have {
				p.links[key] = metrics.WorkPerSecond
			}
		}
		return nil
	})
	return p, err
}
