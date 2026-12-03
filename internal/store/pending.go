package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"time"

	"kairo/internal/instant"
	"kairo/internal/orchestration"
	"kairo/internal/store/selectors"
)

const pendingPrefix = "pending:"

type pendingTask struct {
	scopeID, projectID, queueID, name, queue, project, template string
	leases                                                      []string
	nodes                                                       []string
	ready                                                       bool
}

func loadPendingCandidates(ctx context.Context, tx *sql.Tx, m *planModel) ([]*planCandidate, error) {
	tasks := map[string]*pendingTask{}
	var order []string
	err := eachRow(ctx, tx, `SELECT t.task_scope_id,t.project_scope_id,ts.parent_id,t.name,t.queue_name,p.external_key,t.execution_template_json,
		dt.state,COALESCE(e.state,''),COALESCE(a.exit_code,-1),COALESCE(l.id,''),COALESCE(x.node_id,'')
		FROM orchestration_tasks t
		JOIN coordination_scopes ts ON ts.id=t.task_scope_id
		JOIN coordination_scopes p ON p.id=t.project_scope_id
		JOIN orchestration_task_dependencies d ON d.task_scope_id=t.task_scope_id
		JOIN orchestration_tasks dt ON dt.task_scope_id=d.dependency_task_scope_id
		LEFT JOIN LATERAL (SELECT te.execution_id FROM orchestration_task_executions te WHERE te.task_scope_id=dt.task_scope_id ORDER BY te.execution_ordinal DESC LIMIT 1) cur ON true
		LEFT JOIN execution_requests e ON e.id=cur.execution_id
		LEFT JOIN attempts a ON a.execution_id=e.id
		LEFT JOIN leases l ON l.execution_id=e.id AND l.state IN `+liveLeaseStates+`
		LEFT JOIN executors x ON x.id=l.executor_id
		WHERE t.state='pending' AND t.policy_id=$1
		AND NOT EXISTS(SELECT 1 FROM orchestration_task_executions te JOIN execution_requests o ON o.id=te.execution_id WHERE te.task_scope_id=t.task_scope_id AND o.state<>'terminal')
		AND NOT EXISTS(SELECT 1 FROM admission_gates g WHERE g.scope_id IN(t.project_scope_id,ts.parent_id,t.task_scope_id) AND g.state<>'open')
		ORDER BY t.task_scope_id,d.dependency_task_scope_id`, []any{policyRunToCompletion}, func(rows *sql.Rows) error {
		var scopeID, projectID, queueID, name, queue, project, template, depState, execState, leaseID, node string
		var exit int64
		if err := rows.Scan(&scopeID, &projectID, &queueID, &name, &queue, &project, &template, &depState, &execState, &exit, &leaseID, &node); err != nil {
			return err
		}
		task := tasks[scopeID]
		if task == nil {
			task = &pendingTask{scopeID: scopeID, projectID: projectID, queueID: queueID, name: name, queue: queue, project: project, template: template, ready: true}
			tasks[scopeID] = task
			order = append(order, scopeID)
		}
		switch {
		case depState == "succeeded":
		case leaseID != "":
			task.leases = append(task.leases, leaseID)
			if node != "" && !slices.Contains(task.nodes, node) {
				task.nodes = append(task.nodes, node)
			}
		case execState == "terminal" && exit == 0:
		default:
			task.ready = false
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var candidates []*planCandidate
	var scopes []string
	for _, scopeID := range order {
		task := tasks[scopeID]
		if !task.ready {
			continue
		}
		c, err := pendingCandidate(ctx, tx, task)
		if err != nil {
			return nil, err
		}
		if c != nil {
			candidates = append(candidates, c)
			scopes = append(scopes, task.projectID, task.scopeID)
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	if err = m.loadLabels(ctx, tx, scopes); err != nil {
		return nil, err
	}
	for _, c := range candidates {
		c.label = m.labels[c.execution.ProjectScopeID] + "/" + m.labels[*c.execution.TaskScopeID]
	}
	return candidates, nil
}

func pendingCandidate(ctx context.Context, tx *sql.Tx, task *pendingTask) (*planCandidate, error) {
	var template orchestration.Execution
	if json.Unmarshal([]byte(task.template), &template) != nil || template.Gang != nil {
		return nil, nil
	}
	spec, err := taskExecutionSpec(ScopePath{Project: task.project, Queue: task.queue, Task: task.name}, template, pendingPrefix+task.scopeID, nil)
	if err != nil {
		return nil, nil
	}
	if spec.Image, err = taskImageTx(ctx, tx, task.scopeID); err != nil {
		return nil, err
	}
	if spec, _, _, err = normalizeExecutionSpec(spec); err != nil {
		return nil, nil
	}
	requests, err := specRequestRows(spec)
	if err != nil {
		return nil, nil
	}
	demand := demandOf(requests)
	for _, p := range spec.Ports {
		demand.ports = append(demand.ports, p.Host)
	}
	demand.project = task.projectID
	demand.container = selectors.Container(string(spec.ExecutorSelector))
	argv, _ := json.Marshal(spec.Argv)
	queueID, scopeID := task.queueID, task.scopeID
	c := &planCandidate{
		executionCandidate: executionCandidate{
			execution:    ExecutionRequest{ID: pendingPrefix + task.scopeID, ProjectScopeID: task.projectID, QueueScopeID: &queueID, TaskScopeID: &scopeID, State: "pending"},
			argvJSON:     string(argv),
			selectorJSON: string(spec.ExecutorSelector),
		},
		demand:       demand,
		pending:      true,
		pendingOn:    task.leases,
		pendingNodes: task.nodes,
		pendingAfter: spec.NotBefore,
	}
	if len(spec.Inputs) == 0 {
		c.pendingNodes = nil
	}
	if spec.StartBy != "" {
		c.execution.StartBy = &spec.StartBy
	}
	if spec.FinishBy != "" {
		c.execution.FinishBy = &spec.FinishBy
	}
	return c, nil
}

func settlePending(m *planModel, candidates []*planCandidate) []*planCandidate {
	return slices.DeleteFunc(candidates, func(c *planCandidate) bool {
		if !c.pending {
			return false
		}
		from := m.stamp
		for _, id := range c.pendingOn {
			end, known := m.leaseEnds[id]
			if !known {
				return true
			}
			if end.After(from) {
				from = end
			}
		}
		if after, ok := instant.Parse(c.pendingAfter); ok && after.After(from) {
			from = after
		}
		c.submitted = from
		return false
	})
}

func (p *planner) holdForPending(c *planCandidate, ranks []planRank, options [][]planExecutor) (planPlacement, time.Time) {
	if len(c.pendingNodes) > 0 {
		kept := slices.DeleteFunc(slices.Clone(options[0]), func(e planExecutor) bool { return !slices.Contains(c.pendingNodes, e.nodeID) })
		if len(kept) > 0 {
			options[0] = kept
		}
	}
	placement, _ := p.notYet(c, ranks, options, c.submitted)
	return planPlacement{wait: placement.wait}, time.Time{}
}
