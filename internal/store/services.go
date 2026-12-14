package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"time"
)

const serviceGrantTTL = time.Minute

type ServiceEndpoint struct {
	AttemptID string `json:"attempt_id"`
	Task      string `json:"task"`
	NodeID    string `json:"node_id"`
	PackAddr  string `json:"pack_addr"`
	HostPort  int    `json:"host_port"`
}

type ServiceWait struct {
	Project string `json:"project"`
	Name    string `json:"name"`
	Task    string `json:"task"`
	Reason  string `json:"reason"`
	Message string `json:"message,omitempty"`
	Since   string `json:"since,omitempty"`
}

const (
	ServiceStarting = "starting"
	ServiceQueued   = "queued"
	ServicePending  = "pending"
	ServicePaused   = "paused"
)

func (w *ServiceWait) Error() string {
	text := fmt.Sprintf("%s/%s has no running attempt: task %s is %s", w.Project, w.Name, w.Task, w.Reason)
	if w.Message != "" {
		text += " (" + w.Message + ")"
	}
	return text
}

const serviceDNSSQL = `COALESCE((o.execution_template_json::jsonb)->>'dns','')`

func (s *Store) ServiceEndpoints(ctx context.Context, project, name string, containerPort int) ([]ServiceEndpoint, error) {
	type candidate struct {
		endpoint ServiceEndpoint
		ports    sql.NullString
		vni      sql.NullInt64
	}
	var found []candidate
	err := eachRow(ctx, s.db, `SELECT DISTINCT ON (e.task_scope_id) a.id,t.external_key,x.node_id,COALESCE((x.attributes_json::jsonb)->>'pack_addr',''),e.ports_json,sa.vni
		FROM execution_requests e JOIN coordination_scopes p ON p.id=e.project_scope_id
		JOIN coordination_scopes t ON t.id=e.task_scope_id
		LEFT JOIN orchestration_tasks o ON o.task_scope_id=e.task_scope_id
		JOIN leases l ON l.execution_id=e.id AND l.state='active'
		JOIN attempts a ON a.id=l.attempt_id AND a.state='running'
		JOIN executors x ON x.id=l.executor_id
		LEFT JOIN fabric_service_addresses sa ON sa.kind='attempt' AND sa.owner=a.id
		WHERE e.state='started' AND p.external_key=$1 AND (t.external_key=$2 OR `+serviceDNSSQL+`=$2)
		ORDER BY e.task_scope_id,a.started_at DESC,a.id`, []any{project, name}, func(rows *sql.Rows) error {
		var c candidate
		if err := rows.Scan(&c.endpoint.AttemptID, &c.endpoint.Task, &c.endpoint.NodeID, &c.endpoint.PackAddr, &c.ports, &c.vni); err != nil {
			return err
		}
		found = append(found, c)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, s.serviceWait(ctx, project, name)
	}
	var out []ServiceEndpoint
	var unreachable error
	for _, c := range found {
		e := c.endpoint
		published, err := decodePorts(c.ports)
		if err != nil {
			return nil, err
		}
		for _, p := range published {
			if p.Container == containerPort {
				e.HostPort = p.Host
			}
		}
		if e.HostPort == 0 {
			continue
		}
		if c.vni.Valid {
			var relay, pack string
			err := s.db.QueryRowContext(ctx, `SELECT h.owner,COALESCE((x.attributes_json::jsonb)->>'pack_addr','') FROM fabric_service_addresses h
				JOIN nodes n ON n.id=h.owner AND n.enabled AND n.os='linux'
				JOIN executors x ON x.node_id=n.id AND x.enabled AND COALESCE((x.attributes_json::jsonb)->>'pack_addr','')<>''
				WHERE h.kind='host' AND h.vni=$1 ORDER BY (h.owner=$2) DESC,h.owner,x.id LIMIT 1`, c.vni.Int64, e.NodeID).Scan(&relay, &pack)
			switch {
			case err == nil:
				e.NodeID, e.PackAddr = relay, pack
			case !errors.Is(err, sql.ErrNoRows):
				return nil, err
			}
		}
		if e.PackAddr == "" {
			unreachable = fmt.Errorf("%w: node %s has no transfer endpoint (pack_addr) to reach %s/%s through", ErrNotFound, e.NodeID, project, e.Task)
			continue
		}
		out = append(out, e)
	}
	switch {
	case len(out) > 0:
		return out, nil
	case unreachable != nil:
		return nil, unreachable
	}
	return nil, fmt.Errorf("%w: %s/%s publishes no port %d", ErrNotFound, project, name, containerPort)
}

func (s *Store) serviceWait(ctx context.Context, project, name string) error {
	var best *ServiceWait
	rank := func(reason string) int {
		switch reason {
		case ServiceStarting:
			return 0
		case ServiceQueued:
			return 2
		case ServicePending:
			return 3
		case ServicePaused:
			return 4
		}
		return 1
	}
	err := eachRow(ctx, s.db, `SELECT o.name,COALESCE(e.state,''),COALESCE(w.reason_code,''),COALESCE(w.detail_json,''),COALESCE(w.since,e.submitted_at,o.updated_at),
		EXISTS(SELECT 1 FROM coordination_scopes ts JOIN admission_gates g ON g.scope_id IN(o.project_scope_id,ts.parent_id,o.task_scope_id) AND g.state='closed' WHERE ts.id=o.task_scope_id),
		EXISTS(SELECT 1 FROM leases l WHERE l.execution_id=e.id AND l.state IN('reserved','prepared','active'))
		FROM orchestration_tasks o JOIN coordination_scopes p ON p.id=o.project_scope_id
		LEFT JOIN LATERAL (SELECT x.id,x.state,x.submitted_at FROM execution_requests x WHERE x.task_scope_id=o.task_scope_id AND x.state<>'terminal' ORDER BY x.submitted_at DESC,x.id DESC LIMIT 1) e ON true
		LEFT JOIN admission_waits w ON w.execution_id=e.id
		WHERE p.kind='project' AND p.external_key=$1 AND (o.name=$2 OR `+serviceDNSSQL+`=$2) AND o.state IN('pending','running')
		ORDER BY o.name`, []any{project, name}, func(rows *sql.Rows) error {
		var w ServiceWait
		var state, code, detail string
		var paused, leased bool
		if err := rows.Scan(&w.Task, &state, &code, &detail, &w.Since, &paused, &leased); err != nil {
			return err
		}
		switch {
		case paused:
			w.Reason = ServicePaused
		case leased || state == "authorized" || state == "started":
			w.Reason = ServiceStarting
		case code != "":
			w.Reason = code
			var d map[string]any
			if json.Unmarshal([]byte(detail), &d) == nil {
				w.Message, _ = d["message"].(string)
			}
		case state == "waiting":
			w.Reason = ServiceQueued
		default:
			w.Reason = ServicePending
		}
		if best == nil || rank(w.Reason) < rank(best.Reason) {
			w.Project, w.Name = project, name
			best = &w
		}
		return nil
	})
	if err != nil {
		return err
	}
	if best == nil {
		return fmt.Errorf("%w: %s/%s has no running attempt", ErrNotFound, project, name)
	}
	return best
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

func (s *Store) AuthorizeService(ctx context.Context, nodeID, attemptID string, hostPort int, token string) (string, error) {
	result, err := s.exec(ctx, `DELETE FROM service_grants WHERE token_hash=$1 AND node_id=$2 AND attempt_id=$3 AND host_port=$4 AND expires_at>$5
		AND EXISTS(SELECT 1 FROM attempts a JOIN leases l ON l.attempt_id=a.id AND l.state='active' WHERE a.id=$3 AND a.state='running')`, hashToken(token), nodeID, attemptID, hostPort, time.Now().UTC())
	if err != nil {
		return "", err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return "", ErrUnauthorized
	}
	var address, hostAddress, os, attemptNode string
	var ports sql.NullString
	err = s.db.QueryRowContext(ctx, `SELECT COALESCE(a.address,''),COALESCE(h.address,''),n.os,x.node_id,e.ports_json FROM attempts t
		JOIN execution_requests e ON e.id=t.execution_id JOIN executors x ON x.id=t.executor_id JOIN nodes n ON n.id=$2
		LEFT JOIN fabric_service_addresses a ON a.kind='attempt' AND a.owner=t.id
		LEFT JOIN fabric_service_addresses h ON h.kind='host' AND h.owner=$2 AND h.vni=a.vni
		WHERE t.id=$1`, attemptID, nodeID).Scan(&address, &hostAddress, &os, &attemptNode, &ports)
	if err != nil {
		return "", err
	}
	if address != "" && hostAddress != "" && os == "linux" {
		published, err := decodePorts(ports)
		if err != nil {
			return "", err
		}
		prefix, err := netip.ParsePrefix(address)
		if err != nil {
			return "", err
		}
		for _, p := range published {
			if p.Host == hostPort {
				return netip.AddrPortFrom(prefix.Addr(), uint16(p.Container)).String(), nil
			}
		}
	}
	if attemptNode != nodeID {
		return "", fmt.Errorf("%w: node %s reaches attempt %s on node %s by no path", ErrNotFound, nodeID, attemptID, attemptNode)
	}
	return "127.0.0.1:" + strconv.Itoa(hostPort), nil
}
