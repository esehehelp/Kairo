package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const serviceGrantTTL = time.Minute

type ServiceEndpoint struct {
	AttemptID string `json:"attempt_id"`
	NodeID    string `json:"node_id"`
	PackAddr  string `json:"pack_addr"`
	HostPort  int    `json:"host_port"`
}

func (s *Store) ServiceEndpoint(ctx context.Context, project, task string, containerPort int) (ServiceEndpoint, error) {
	var e ServiceEndpoint
	var ports sql.NullString
	err := s.db.QueryRowContext(ctx, `SELECT a.id,x.node_id,COALESCE((x.attributes_json::jsonb)->>'pack_addr',''),e.ports_json
		FROM execution_requests e JOIN coordination_scopes p ON p.id=e.project_scope_id
		JOIN coordination_scopes t ON t.id=e.task_scope_id
		JOIN leases l ON l.execution_id=e.id AND l.state='active'
		JOIN attempts a ON a.id=l.attempt_id AND a.state='running'
		JOIN executors x ON x.id=l.executor_id
		WHERE e.state='started' AND p.external_key=$1 AND t.external_key=$2 ORDER BY a.started_at DESC LIMIT 1`, project, task).Scan(&e.AttemptID, &e.NodeID, &e.PackAddr, &ports)
	if errors.Is(err, sql.ErrNoRows) {
		return e, fmt.Errorf("%w: %s/%s has no running attempt", ErrNotFound, project, task)
	}
	if err != nil {
		return e, err
	}
	published, err := decodePorts(ports)
	if err != nil {
		return e, err
	}
	for _, p := range published {
		if p.Container == containerPort {
			e.HostPort = p.Host
		}
	}
	if e.HostPort == 0 {
		return e, fmt.Errorf("%w: %s/%s publishes no port %d", ErrNotFound, project, task, containerPort)
	}
	if e.PackAddr == "" {
		return e, fmt.Errorf("%w: node %s has no transfer endpoint (pack_addr) to reach %s/%s through", ErrNotFound, e.NodeID, project, task)
	}
	return e, nil
}

func (s *Store) GrantService(ctx context.Context, e ServiceEndpoint) (string, error) {
	token, hash, err := newSecret("kairo_service_")
	if err != nil {
		return "", err
	}
	stamp := time.Now().UTC()
	if _, err = s.exec(ctx, `DELETE FROM service_grants WHERE expires_at<$1`, stamp); err != nil {
		return "", err
	}
	_, err = s.exec(ctx, `INSERT INTO service_grants(token_hash,attempt_id,node_id,host_port,expires_at) VALUES($1,$2,$3,$4,$5)`, hash, e.AttemptID, e.NodeID, e.HostPort, stamp.Add(serviceGrantTTL))
	return token, err
}

func (s *Store) AuthorizeService(ctx context.Context, nodeID, attemptID string, hostPort int, token string) error {
	result, err := s.exec(ctx, `DELETE FROM service_grants WHERE token_hash=$1 AND node_id=$2 AND attempt_id=$3 AND host_port=$4 AND expires_at>$5`, hashToken(token), nodeID, attemptID, hostPort, time.Now().UTC())
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return ErrUnauthorized
	}
	return nil
}
