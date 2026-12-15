package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"

	"kairo/internal/orchestration"
)

type Port struct {
	Container int      `json:"container"`
	Host      int      `json:"host,omitempty"`
	Allow     []string `json:"allow,omitempty"`
}

func normalizePorts(ports []Port) ([]Port, error) {
	if len(ports) == 0 {
		return nil, nil
	}
	seen := map[int]bool{}
	out := make([]Port, 0, len(ports))
	for _, p := range ports {
		if p.Host == 0 {
			p.Host = p.Container
		}
		if p.Container < 1 || p.Container > 65535 || p.Host < 1 || p.Host > 65535 {
			return nil, fmt.Errorf("ports: container %d, host %d: a port is 1 to 65535", p.Container, p.Host)
		}
		if seen[p.Host] {
			return nil, fmt.Errorf("ports: host port %d is published twice", p.Host)
		}
		seen[p.Host] = true
		allow, err := orchestration.NormalizePortAllow(p.Allow)
		if err != nil {
			return nil, err
		}
		p.Allow = allow
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Host < out[j].Host })
	return out, nil
}

func portsJSON(ports []Port) (any, error) {
	if len(ports) == 0 {
		return nil, nil
	}
	body, err := json.Marshal(ports)
	if err != nil {
		return nil, err
	}
	return string(body), nil
}

func decodePorts(raw sql.NullString) ([]Port, error) {
	if !raw.Valid || raw.String == "" {
		return nil, nil
	}
	var ports []Port
	if err := json.Unmarshal([]byte(raw.String), &ports); err != nil {
		return nil, fmt.Errorf("ports: %w", err)
	}
	return ports, nil
}

func launchPortsTx(ctx context.Context, q queryer, executionID string) ([]Port, error) {
	var raw sql.NullString
	err := q.QueryRowContext(ctx, `SELECT ports_json FROM execution_requests WHERE id=$1`, executionID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return decodePorts(raw)
}

func portKey(node string, host int) string { return node + "\x00" + strconv.Itoa(host) }
