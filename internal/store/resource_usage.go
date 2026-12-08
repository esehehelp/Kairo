package store

import (
	"context"
	"database/sql"
)

type ResourceUsage struct {
	TotalBytes   *int64           `json:"total_bytes,omitempty"`
	FreeBytes    *int64           `json:"free_bytes,omitempty"`
	Utilization  *float64         `json:"utilization,omitempty"`
	Reserved     int64            `json:"reserved,omitempty"`
	Holders      []ResourceHolder `json:"holders,omitempty"`
	Device       *DeviceReading   `json:"device,omitempty"`
	TemperatureC *float64         `json:"temperature_c,omitempty"`
	HotSince     *string          `json:"hot_since,omitempty"`
}

type ResourceHolder struct {
	ExecutionID string `json:"execution_id"`
	LeaseState  string `json:"lease_state"`
	Quantity    int64  `json:"quantity"`
	Project     string `json:"project"`
	Queue       string `json:"queue,omitempty"`
	Task        string `json:"task,omitempty"`
}

func (s *Store) ListResourceUsage(ctx context.Context) (map[string]ResourceUsage, error) {
	out := map[string]ResourceUsage{}
	err := eachRow(ctx, s.db, `SELECT r.id,o.total_bytes,o.free_bytes,o.utilization,o.temperature_c,r.hot_since FROM resource_instances r
		JOIN resource_observations o ON o.id=(SELECT id FROM resource_observations WHERE resource_id=r.id ORDER BY id DESC LIMIT 1)`, nil, func(rows *sql.Rows) error {
		var id string
		var u ResourceUsage
		if err := rows.Scan(&id, &u.TotalBytes, &u.FreeBytes, &u.Utilization, &u.TemperatureC, &u.HotSince); err != nil {
			return err
		}
		out[id] = u
		return nil
	})
	if err != nil {
		return nil, err
	}
	err = eachRow(ctx, s.db, `SELECT li.resource_id,li.kind,li.quantity,l.state,e.id,p.external_key,q.external_key,t.external_key,l.created_at,l.id
		FROM lease_items li JOIN leases l ON l.id=li.lease_id JOIN execution_requests e ON e.id=l.execution_id
		JOIN coordination_scopes p ON p.id=e.project_scope_id LEFT JOIN coordination_scopes q ON q.id=e.queue_scope_id LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id
		WHERE li.resource_id IS NOT NULL AND li.kind NOT IN('cpu','ram') AND l.state IN`+liveLeaseStates+`
		UNION ALL
		SELECT r.id,r.kind,CASE WHEN r.kind='ram' THEN COALESCE(u.ram_held_bytes,u.ram_bytes,0) ELSE COALESCE(u.cpu_millis,0) END,l.state,e.id,p.external_key,q.external_key,t.external_key,l.created_at,l.id
		FROM resource_instances r JOIN executors x ON x.node_id=r.node_id JOIN leases l ON l.executor_id=x.id JOIN execution_requests e ON e.id=l.execution_id
		LEFT JOIN attempt_usage u ON u.attempt_id=l.attempt_id
		JOIN coordination_scopes p ON p.id=e.project_scope_id LEFT JOIN coordination_scopes q ON q.id=e.queue_scope_id LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id
		WHERE r.kind IN('cpu','ram') AND l.state IN`+liveLeaseStates+`
		ORDER BY 1,9,10`, nil, func(rows *sql.Rows) error {
		var resourceID, kind string
		var h ResourceHolder
		var queue, task sql.NullString
		var created, leaseID string
		if err := rows.Scan(&resourceID, &kind, &h.Quantity, &h.LeaseState, &h.ExecutionID, &h.Project, &queue, &task, &created, &leaseID); err != nil {
			return err
		}
		h.Queue, h.Task = queue.String, task.String
		u := out[resourceID]
		if kind != "gpu" {
			u.Reserved += h.Quantity
		}
		u.Holders = append(u.Holders, h)
		out[resourceID] = u
		return nil
	})
	if err != nil {
		return nil, err
	}
	readings, err := s.deviceReadings(ctx)
	if err != nil {
		return nil, err
	}
	for id, reading := range readings {
		u := out[id]
		u.Device = &reading
		out[id] = u
	}
	return out, nil
}
