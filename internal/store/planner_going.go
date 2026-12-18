package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"kairo/internal/machine"
)

type taskGoing struct {
	continueAfterLoss, accepts bool
}

func (m *planModel) loadGoing(ctx context.Context, tx *sql.Tx) error {
	m.goes = map[string]bool{}
	if err := eachRow(ctx, tx, `SELECT declaration_json FROM machine_hosts`, nil, func(rows *sql.Rows) error {
		var body string
		if err := rows.Scan(&body); err != nil {
			return err
		}
		var host machine.Host
		if json.Unmarshal([]byte(body), &host) != nil || !host.ComesAndGoes {
			return nil
		}
		for _, node := range host.Nodes {
			m.goes[node] = true
		}
		return nil
	}); err != nil {
		return err
	}
	m.taskGoing = map[string]taskGoing{}
	if len(m.goes) == 0 {
		return nil
	}
	return eachRow(ctx, tx, `SELECT task_scope_id,COALESCE((execution_template_json::jsonb->>'continue_after_loss')::boolean,false),
		COALESCE((execution_template_json::jsonb->>'nodes_that_come_and_go')::boolean,false) FROM orchestration_tasks
		WHERE execution_template_json::jsonb->>'continue_after_loss'='true' OR execution_template_json::jsonb->>'nodes_that_come_and_go'='true'`, nil, func(rows *sql.Rows) error {
		var scope string
		var t taskGoing
		if err := rows.Scan(&scope, &t.continueAfterLoss, &t.accepts); err != nil {
			return err
		}
		m.taskGoing[scope] = t
		return nil
	})
}

func (p *planner) survivesGoing(c *planCandidate) bool {
	t := p.m.taskGoing[deref(c.execution.TaskScopeID)]
	if t.accepts {
		return true
	}
	if c.gangID != "" || c.execution.Persistent {
		return false
	}
	return c.execution.Preemptible || t.continueAfterLoss
}

func (p *planner) offGoingNodes(c *planCandidate, slots []planExecutor) ([]planExecutor, string) {
	if len(p.m.goes) == 0 || p.survivesGoing(c) {
		return slots, ""
	}
	kept := slots[:0:0]
	var passed []string
	for _, e := range slots {
		if p.m.goes[e.nodeID] {
			passed = append(passed, e.nodeID)
			continue
		}
		kept = append(kept, e)
	}
	if len(passed) == 0 {
		return slots, ""
	}
	return kept, fmt.Sprintf("; %s come%s and go%s (comes_and_goes in its host.toml), and only work that outlives a node's going is placed there: a preemptible task, a continue_after_loss task, or one with nodes_that_come_and_go = true", strings.Join(passed, ", "), plural(len(passed) == 1, "s", ""), plural(len(passed) == 1, "es", ""))
}

func plural(one bool, single, many string) string {
	if one {
		return single
	}
	return many
}
