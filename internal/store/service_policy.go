package store

import (
	"context"
	"database/sql"
	"fmt"
	"path"
	"slices"
	"strings"
)

const (
	ServicePolicyCount = "count"
	ServicePolicyDrop  = "drop"
	ServicePolicyOff   = "off"
)

type ServicePolicy struct {
	Mode  string       `json:"mode"`
	Local []string     `json:"local,omitempty"`
	Hosts []string     `json:"hosts,omitempty"`
	Pairs []PolicyPair `json:"pairs,omitempty"`
	Ports []PolicyPort `json:"ports,omitempty"`
}

type PolicyPair struct {
	Src string `json:"src"`
	Dst string `json:"dst"`
}

type PolicyPort struct {
	Src  string `json:"src"`
	Dst  string `json:"dst"`
	Port int    `json:"port"`
}

type policyMember struct {
	address, project, task, node string
	ports                        []Port
}

func ServicePolicyMode(mode string) string {
	switch mode {
	case ServicePolicyDrop, ServicePolicyOff:
		return mode
	default:
		return ServicePolicyCount
	}
}

func allowReaches(entry string, from policyMember) bool {
	kind, target, _ := strings.Cut(entry, ":")
	switch kind {
	case "project":
		return from.project == target || strings.HasPrefix(from.project, target+"-")
	case "task":
		project, glob, _ := strings.Cut(target, "/")
		ok, err := path.Match(glob, from.task)
		return project == from.project && err == nil && ok
	}
	return false
}

func computeServicePolicy(mode, nodeID string, members []policyMember, hosts []string) *ServicePolicy {
	p := &ServicePolicy{Mode: mode, Hosts: slices.Clone(hosts)}
	slices.Sort(p.Hosts)
	for _, dst := range members {
		if dst.node == nodeID {
			p.Local = append(p.Local, dst.address)
		}
		for _, src := range members {
			if src.address == dst.address || dst.node != nodeID && src.node != nodeID {
				continue
			}
			if src.project == dst.project {
				if dst.node == nodeID {
					p.Pairs = append(p.Pairs, PolicyPair{Src: src.address, Dst: dst.address})
				}
				continue
			}
			for _, port := range dst.ports {
				if slices.ContainsFunc(port.Allow, func(a string) bool { return allowReaches(a, src) }) {
					p.Ports = append(p.Ports, PolicyPort{Src: src.address, Dst: dst.address, Port: port.Container})
				}
			}
		}
	}
	slices.Sort(p.Local)
	p.Local = slices.Compact(p.Local)
	slices.SortFunc(p.Pairs, func(a, b PolicyPair) int { return strings.Compare(a.Src+" "+a.Dst, b.Src+" "+b.Dst) })
	p.Pairs = slices.Compact(p.Pairs)
	slices.SortFunc(p.Ports, func(a, b PolicyPort) int {
		if c := strings.Compare(a.Src+" "+a.Dst, b.Src+" "+b.Dst); c != 0 {
			return c
		}
		return a.Port - b.Port
	})
	p.Ports = slices.Compact(p.Ports)
	return p
}

func servicePolicyTx(ctx context.Context, tx *sql.Tx, vni int, nodeID, mode string) (*ServicePolicy, error) {
	var members []policyMember
	err := eachRow(ctx, tx, `SELECT DISTINCT split_part(sa.address,'/',1),p.external_key,COALESCE(t.external_key,''),x.node_id,e.ports_json FROM fabric_service_addresses sa
		JOIN attempts a ON a.id=sa.owner AND a.state IN('authorized','running','quiescing')
		JOIN execution_requests e ON e.id=a.execution_id
		JOIN coordination_scopes p ON p.id=e.project_scope_id
		LEFT JOIN coordination_scopes t ON t.id=e.task_scope_id
		JOIN executors x ON x.id=a.executor_id
		WHERE sa.kind='attempt' AND sa.vni=$1`, []any{vni}, func(rows *sql.Rows) error {
		var m policyMember
		var ports sql.NullString
		if err := rows.Scan(&m.address, &m.project, &m.task, &m.node, &ports); err != nil {
			return err
		}
		var err error
		if m.ports, err = decodePorts(ports); err != nil {
			return fmt.Errorf("the ports of the service at %s (project %s): %w", m.address, m.project, err)
		}
		members = append(members, m)
		return nil
	})
	if err != nil {
		return nil, err
	}
	var hosts []string
	err = eachRow(ctx, tx, `SELECT split_part(address,'/',1) FROM fabric_service_addresses WHERE kind='host' AND vni=$1`, []any{vni}, func(rows *sql.Rows) error {
		var h string
		if err := rows.Scan(&h); err != nil {
			return err
		}
		hosts = append(hosts, h)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return computeServicePolicy(mode, nodeID, members, hosts), nil
}
