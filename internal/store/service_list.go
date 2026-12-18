package store

import (
	"context"
	"database/sql"
	"errors"
	"net/netip"
	"slices"
)

type RunningService struct {
	Project   string `json:"project"`
	Task      string `json:"task"`
	DNS       string `json:"dns,omitempty"`
	AttemptID string `json:"attempt_id"`
	NodeID    string `json:"node_id"`
	Address   string `json:"address"`
	Ports     []int  `json:"ports"`
}

func (s *Store) RunningServices(ctx context.Context) ([]RunningService, error) {
	return s.runningServices(ctx, func(_ string, ports []Port) ([]int, bool) {
		out := []int{}
		for _, port := range ports {
			out = append(out, port.Container)
		}
		return out, true
	})
}

func (s *Store) RunningServicesFor(ctx context.Context, attemptID string) ([]RunningService, error) {
	var from policyMember
	err := s.db.QueryRowContext(ctx, `SELECT p.external_key,COALESCE(t.external_key,'') FROM attempts a JOIN execution_requests e ON e.id=a.execution_id
		JOIN coordination_scopes p ON p.id=e.project_scope_id LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id WHERE a.id=$1`, attemptID).Scan(&from.project, &from.task)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return s.runningServices(ctx, func(project string, ports []Port) ([]int, bool) {
		out := []int{}
		for _, port := range ports {
			if project == from.project || slices.ContainsFunc(port.Allow, func(a string) bool { return allowReaches(a, from) }) {
				out = append(out, port.Container)
			}
		}
		return out, project == from.project || len(out) > 0
	})
}

func (s *Store) runningServices(ctx context.Context, reached func(project string, ports []Port) ([]int, bool)) ([]RunningService, error) {
	out := []RunningService{}
	err := eachRow(ctx, s.db, `SELECT p.external_key,COALESCE(t.external_key,e.client_request_id),`+serviceDNSSQL+`,a.id,x.node_id,sa.address,e.ports_json
		FROM fabric_service_addresses sa JOIN attempts a ON a.id=sa.owner AND a.state IN('authorized','running','quiescing')
		JOIN execution_requests e ON e.id=a.execution_id JOIN coordination_scopes p ON p.id=e.project_scope_id
		LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id JOIN executors x ON x.id=a.executor_id
		LEFT JOIN orchestration_tasks o ON o.task_scope_id=e.task_scope_id
		WHERE sa.kind='attempt' ORDER BY 1,2,a.id`, nil, func(rows *sql.Rows) error {
		var r RunningService
		var ports sql.NullString
		if err := rows.Scan(&r.Project, &r.Task, &r.DNS, &r.AttemptID, &r.NodeID, &r.Address, &ports); err != nil {
			return err
		}
		if p, err := netip.ParsePrefix(r.Address); err == nil {
			r.Address = p.Addr().String()
		}
		published, err := decodePorts(ports)
		if err != nil {
			return err
		}
		var ok bool
		if r.Ports, ok = reached(r.Project, published); ok {
			out = append(out, r)
		}
		return nil
	})
	return out, err
}
