package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

const AlertAgentBuild = "agent_build"

type NodeBuild struct {
	NodeID string `json:"node_id"`
	Build  string `json:"build"`
	Since  string `json:"since,omitempty"`
}

func (s *Store) RecordNodeBuild(ctx context.Context, nodeID, build string) error {
	_, err := s.exec(ctx, `UPDATE nodes SET build_at=CASE WHEN build=$2 AND build_at IS NOT NULL THEN build_at ELSE $3 END,build=$2 WHERE id=$1`, nodeID, build, now())
	return err
}

func liveNodeCondition(seen, valid int) string {
	return fmt.Sprintf(`n.enabled AND (
		EXISTS(SELECT 1 FROM executors x WHERE x.node_id=n.id AND (x.last_seen_at)::timestamptz>($%d)::timestamptz)
		OR EXISTS(SELECT 1 FROM resource_instances r WHERE r.node_id=n.id
			AND (SELECT o.valid_until FROM resource_observations o WHERE o.resource_id=r.id ORDER BY o.id DESC LIMIT 1)::timestamptz>($%d)::timestamptz))`, seen, valid)
}

func liveNodeArgs() []any {
	t := time.Now().UTC()
	return []any{t.Add(-executorLiveWindow).Format(time.RFC3339Nano), t.Format(time.RFC3339Nano)}
}

func liveNodes(ctx context.Context, q queryer) (map[string]bool, error) {
	live := map[string]bool{}
	err := eachRow(ctx, q, `SELECT n.id FROM nodes n WHERE `+liveNodeCondition(1, 2), liveNodeArgs(), func(rows *sql.Rows) error {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		live[id] = true
		return nil
	})
	return live, err
}

func (s *Store) LiveNodeBuilds(ctx context.Context) ([]NodeBuild, error) {
	out := []NodeBuild{}
	err := eachRow(ctx, s.db, `SELECT n.id,COALESCE(n.build,''),COALESCE(n.build_at,'') FROM nodes n WHERE `+liveNodeCondition(1, 2)+` ORDER BY 1`, liveNodeArgs(), func(rows *sql.Rows) error {
		var b NodeBuild
		if err := rows.Scan(&b.NodeID, &b.Build, &b.Since); err != nil {
			return err
		}
		out = append(out, b)
		return nil
	})
	return out, err
}

func (s *Store) agentBuildAlerts(ctx context.Context) ([]ControlAlert, error) {
	if s.build == "" || s.build == "unknown" {
		return nil, nil
	}
	nodes, err := s.LiveNodeBuilds(ctx)
	if err != nil {
		return nil, err
	}
	var out []ControlAlert
	for _, n := range nodes {
		if n.Build == s.build {
			continue
		}
		since := s.started
		if at, err := time.Parse(time.RFC3339Nano, n.Since); err == nil && at.After(since) {
			since = at
		}
		a := ControlAlert{Kind: AlertAgentBuild, Subject: n.NodeID, NodeID: n.NodeID, Since: formatInstant(since, time.UTC)}
		if n.Build == "" {
			a.Message = fmt.Sprintf("node %s's agent does not say its build, so it is older than the daemon's %s: replace it from that build (ops/replace-linux-agents.sh, ops/windows/replace-agent.ps1)", n.NodeID, s.build)
		} else {
			a.Message = fmt.Sprintf("node %s's agent runs build %s, the daemon %s: replace it from the daemon's build (ops/replace-linux-agents.sh, ops/windows/replace-agent.ps1)", n.NodeID, n.Build, s.build)
		}
		out = append(out, a)
	}
	return out, nil
}
