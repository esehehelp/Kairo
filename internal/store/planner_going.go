package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"kairo/internal/store/data"
)

type taskGoing struct {
	continueAfterLoss, accepts bool
}

func (m *planModel) loadGoing(ctx context.Context, tx *sql.Tx) error {
	var err error
	if m.goes, err = data.GoingNodesTx(ctx, tx); err != nil {
		return err
	}
	m.taskGoing = map[string]taskGoing{}
	if len(m.goes) == 0 {
		return nil
	}
	return eachRow(ctx, tx, `SELECT task_scope_id,COALESCE((execution_template_json::jsonb->>'continue_after_loss')::boolean,false),
		COALESCE((execution_template_json::jsonb->>'nodes_that_come_and_go')::boolean,false) FROM orchestration_tasks
		WHERE state IN('pending','running') AND (execution_template_json::jsonb->>'continue_after_loss'='true' OR execution_template_json::jsonb->>'nodes_that_come_and_go'='true')`, nil, func(rows *sql.Rows) error {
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

func attemptOnNodeThatComesAndGoesTx(ctx context.Context, tx *sql.Tx, attemptID string) (bool, error) {
	var node string
	err := tx.QueryRowContext(ctx, `SELECT x.node_id FROM attempts a JOIN executors x ON x.id=a.executor_id WHERE a.id=$1`, attemptID).Scan(&node)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	goes, err := data.GoingNodesTx(ctx, tx)
	return goes[node], err
}

const silentBeforeAway = 3 * time.Minute

type NodePresence struct {
	NodeID    string `json:"node_id"`
	LastHeard string `json:"last_heard,omitempty"`
	Away      bool   `json:"away"`
}

func (s *Store) NodesThatComeAndGo(ctx context.Context) ([]NodePresence, error) {
	goes, err := data.GoingNodesTx(ctx, s.db)
	if err != nil || len(goes) == 0 {
		return []NodePresence{}, err
	}
	heard := map[string]time.Time{}
	if err := eachRow(ctx, s.db, `SELECT node_id,COALESCE(MAX(last_seen_at),'') FROM executors GROUP BY node_id`, nil, func(rows *sql.Rows) error {
		var node, seen string
		if err := rows.Scan(&node, &seen); err != nil {
			return err
		}
		if at, err := time.Parse(time.RFC3339Nano, seen); err == nil {
			heard[node] = at
		}
		return nil
	}); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	out := make([]NodePresence, 0, len(goes))
	for node := range goes {
		p := NodePresence{NodeID: node, Away: true}
		if at, ok := heard[node]; ok {
			p.LastHeard = at.Format(time.RFC3339Nano)
			p.Away = now.Sub(at) > silentBeforeAway
		}
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out, nil
}
